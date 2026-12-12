###############################################################################
# bedrock.tf — Amazon Bedrock models for SEMOSS. var.bedrock_models is the single
# source of truth for both halves:
#   * BEDROCK_MODELS (JSON): the image's render_bedrock_models.py writes one SEMOSS
#     model definition per entry at every start, with stable ids;
#   * the task role's IAM permissions, scoped to exactly these models.
# No access keys are stored: the model client uses the task role through the SDK's
# default credential chain.
#
# To add a model: append it to bedrock_models (and enable it for the account in
# Bedrock) and apply - no image rebuild. SEMOSS_ENGINE_TAGS (var.engine_tags) is
# rendered here too; it must name the same models.
###############################################################################

locals {
  bedrock_region = coalesce(var.bedrock_region, var.region)

  # Optional keys are left out when unset so SEMOSS keeps its default for them.
  bedrock_models_json = jsonencode([
    for m in var.bedrock_models : merge(
      { name = m.name, model = m.model_id, kind = m.kind },
      m.temperature == null ? {} : { temperature = m.temperature },
      m.reasoning == null ? {} : { reasoning = m.reasoning },
    )
  ])

  engine_tags_json = length(var.engine_tags) == 0 ? "" : jsonencode([
    for t in var.engine_tags : { type = t.type, name = t.name, tags = t.tags }
  ])

  # "us-gov.*" ids are inference profiles: IAM needs the profile ARN (in the
  # account and region) plus the underlying foundation model in whichever GovCloud
  # region the profile routes to.
  bedrock_profile_ids = [for m in var.bedrock_models : m.model_id if startswith(m.model_id, "us-gov.")]
  bedrock_direct_ids  = [for m in var.bedrock_models : m.model_id if !startswith(m.model_id, "us-gov.")]

  bedrock_resource_arns = distinct(concat(
    [for id in local.bedrock_profile_ids : "arn:${local.partition}:bedrock:${local.bedrock_region}:${local.account_id}:inference-profile/${id}"],
    [for id in local.bedrock_profile_ids : "arn:${local.partition}:bedrock:*::foundation-model/${trimprefix(id, "us-gov.")}"],
    [for id in local.bedrock_direct_ids : "arn:${local.partition}:bedrock:${local.bedrock_region}::foundation-model/${id}"],
  ))
}

# Warn (not fail) when a tag names a model that is not defined: the tag step
# waits for the engine in the background and would never find it.
check "engine_tags_name_defined_models" {
  assert {
    condition = alltrue([
      for t in var.engine_tags : upper(t.type) != "MODEL" || contains([for m in var.bedrock_models : m.name], t.name)
    ])
    error_message = "engine_tags has a MODEL entry whose name is not in bedrock_models; that tag will never be applied."
  }
}

data "aws_iam_policy_document" "task_bedrock" {
  statement {
    sid    = "InvokeSelectedBedrockModels"
    effect = "Allow"
    actions = [
      "bedrock:InvokeModel",
      "bedrock:InvokeModelWithResponseStream",
      "bedrock:CountTokens",
    ]
    resources = local.bedrock_resource_arns
  }
}
