@PluginSubGroup(
    title = "AWS GuardDuty",
    description = """
        Tasks to list, read, archive and rate Amazon GuardDuty findings, and a trigger that starts a flow on new or updated findings.""",
    categories = { PluginSubGroup.PluginCategory.CLOUD, PluginSubGroup.PluginCategory.INFRASTRUCTURE }
)
package io.kestra.plugin.aws.guardduty;

import io.kestra.core.models.annotations.PluginSubGroup;
