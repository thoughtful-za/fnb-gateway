#!/usr/bin/env bash
# Build the arm64 Lambdas with cargo-lambda and deploy one stage with AWS SAM.
#
#   STAGE=sandbox scripts/deploy.sh
#
# Uses whatever AWS credentials are in the environment (the fnb-gateway deployer). Nothing
# account-specific is stored in the repo: the account id and caller ARN are read at deploy time.
# Optional env: ALLOWED_PRINCIPALS, C3_PRINCIPALS, SMOKE_PRINCIPALS (comma-separated ARNs),
# CUSTOM_DOMAIN + CERT_ARN, WEBHOOK_DELIVERY (disabled|dry_run|live), DEPLOY_BUCKET,
# C3_WEBHOOK_URL, FNB_BASE_URL, FNB_TOKEN_URL, BACKFILL_DAYS. Put them in infra/$STAGE.env (gitignored).
set -euo pipefail
cd "$(dirname "$0")/.."

STAGE="${STAGE:-sandbox}"
# Deployment-private settings (endpoints, principal ARNs) live in an untracked infra/$STAGE.env.
if [[ -f "infra/$STAGE.env" ]]; then set -a; . "infra/$STAGE.env"; set +a; fi
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-af-south-1}}"
if [[ "$STAGE" != "sandbox" && "${CONFIRM_PROD:-}" != "yes" ]]; then
  echo "Refusing to deploy stage '$STAGE' without CONFIRM_PROD=yes (prod deploys need the owner's explicit approval)." >&2
  exit 1
fi
# Every deploy is stamped with the commit it came from, so deployed versions map to commits.
# Prod only deploys a clean tree sitting exactly on a release tag (vMAJOR.MINOR.PATCH).
if [[ "$STAGE" == "prod" ]]; then
  if [[ -n "$(git status --porcelain)" ]]; then
    echo "Refusing prod deploy: working tree is not clean." >&2; exit 1
  fi
  RELEASE="$(git describe --tags --exact-match --match 'v[0-9]*' 2>/dev/null || true)"
  if [[ -z "$RELEASE" ]]; then
    echo "Refusing prod deploy: HEAD is not on a release tag (git tag -s vX.Y.Z)." >&2; exit 1
  fi
else
  RELEASE="$(git describe --tags --always --dirty --match 'v[0-9]*')"
fi
echo "Deploying release $RELEASE ($(git rev-parse HEAD)) to $STAGE"
MOCK_FEED="false"
[[ "$STAGE" == "sandbox" ]] && MOCK_FEED="${MOCK_FEED_OVERRIDE:-true}"

ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
CALLER="$(aws sts get-caller-identity --query Arn --output text)"
BUCKET="${DEPLOY_BUCKET:-fnb-gateway-artifacts-${ACCOUNT}-${REGION}}"

if ! aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  echo "Creating deploy bucket $BUCKET"
  aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" \
    --create-bucket-configuration LocationConstraint="$REGION" >/dev/null
  aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
    '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
fi

echo "Building arm64 Lambdas"
cargo lambda build --release --arm64 -p gateway-lambdas
TARGET_DIR="${CARGO_TARGET_DIR:-target}"
for fn in api poller dispatcher; do
  mkdir -p "infra/.artifacts/$fn"
  cp "$TARGET_DIR/lambda/$fn/bootstrap" "infra/.artifacts/$fn/bootstrap"
done

ALLOWED="${ALLOWED_PRINCIPALS:-$CALLER}"
[[ -n "${C3_PRINCIPALS:-}" ]] && ALLOWED="$ALLOWED,$C3_PRINCIPALS"
PARAMS=(
  "Stage=$STAGE"
  "Release=$RELEASE"
  "MockFeed=$MOCK_FEED"
  "AllowedPrincipalArns=$ALLOWED"
  "WebhookDelivery=${WEBHOOK_DELIVERY:-dry_run}"
)
[[ -n "${BACKFILL_DAYS:-}" ]] && PARAMS+=("BackfillDays=$BACKFILL_DAYS")
[[ -n "${C3_WEBHOOK_URL:-}" ]] && PARAMS+=("C3WebhookUrl=$C3_WEBHOOK_URL")
[[ -n "${FNB_BASE_URL:-}" ]] && PARAMS+=("FnbBaseUrl=$FNB_BASE_URL")
[[ -n "${FNB_TOKEN_URL:-}" ]] && PARAMS+=("FnbTokenUrl=$FNB_TOKEN_URL")
[[ -n "${C3_PRINCIPALS:-}" ]] && PARAMS+=("C3PrincipalArns=$C3_PRINCIPALS")
[[ "$STAGE" == "sandbox" ]] && PARAMS+=("SmokePrincipalArns=${SMOKE_PRINCIPALS:-$CALLER}")
if [[ -n "${CUSTOM_DOMAIN:-}" && -n "${CERT_ARN:-}" ]]; then
  PARAMS+=("CustomDomainName=$CUSTOM_DOMAIN" "CertificateArn=$CERT_ARN")
fi

sam deploy \
  --template-file infra/template.yaml \
  --stack-name "fnb-gateway-$STAGE" \
  --s3-bucket "$BUCKET" --s3-prefix "$STAGE" \
  --region "$REGION" \
  --capabilities CAPABILITY_NAMED_IAM CAPABILITY_AUTO_EXPAND \
  --no-fail-on-empty-changeset --no-confirm-changeset ${SAM_EXTRA_ARGS:-} \
  --tags project=fnb-gateway stage="$STAGE" release="$RELEASE" commit="$(git rev-parse HEAD)" \
  --parameter-overrides "${PARAMS[@]}"

echo "Seeding consumers and (sandbox) the mock account"
python3 scripts/invoke.py "fnb-gateway-$STAGE-poller" '{"action":"seed"}'
aws cloudformation describe-stacks --region "$REGION" --stack-name "fnb-gateway-$STAGE" \
  --query 'Stacks[0].Outputs' --output table
