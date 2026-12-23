# How to use the AWS GuardDuty plugin

The `guardduty` sub-plugin reads Amazon GuardDuty findings from your Kestra flows, archives and rates them, and starts flows on new findings, using the same AWS credentials as the rest of your `plugin-aws` tasks.

## Authentication

All GuardDuty tasks inherit the standard `plugin-aws` authentication. GuardDuty is a regional service, so set `region` to the region of the findings, and use one task or trigger per region.

The IAM identity needs the permissions of the tasks you use: `guardduty:ListDetectors`, `guardduty:ListFindings`, `guardduty:GetFindings`, `guardduty:ArchiveFindings`, `guardduty:UnarchiveFindings` and `guardduty:UpdateFindingsFeedback`.

## Detector

Findings belong to a detector, and an account has one detector per region. Leave `detectorId` empty to let the task look it up. Set it to save that request, or when the IAM identity does not have `guardduty:ListDetectors`.

## Choosing a task

| Task | Use when |
|---|---|
| `ListDetectors` | You want the detector ID of a region, or to check that it has one |
| `List` | You want the findings that match a severity, a type or any other field |
| `Get` | You already have finding IDs and want their full content |
| `Archive` | You want to move findings out of the active queue, or back into it |
| `UpdateFeedback` | You want to mark findings as useful or not useful |
| `Trigger` | You want a flow to start on new or updated findings |

## Filters

`minSeverity` goes from 0 to 10: GuardDuty rates findings from 1.0 to 3.9 as low, 4.0 to 6.9 as medium, 7.0 to 8.9 as high and 9.0 to 10.0 as critical. Archived findings are left out unless `includeArchived` is `true`.

`List` also accepts `criteria`, a map of finding fields to conditions. The operators are `eq`, `neq`, `gt`, `gte`, `lt` and `lte`:

```yaml
criteria:
  type:
    eq:
      - "Recon:EC2/PortProbeUnprotectedPort"
  severity:
    lt: 4
```

## Trigger

`Trigger` polls GuardDuty every `interval` (default `PT5M`) and starts one execution for the new findings. `trigger.uri` is an ION file in internal storage with the full findings, oldest update first. `trigger.ids` and `trigger.count` hold their IDs and number.

- **First poll.** It starts from the current time. Existing findings do not start an execution until GuardDuty updates them.
- **Paused trigger.** A trigger that is enabled again resumes from its last poll, so it reports the findings updated in the meantime. Delete its KV entry to start again from the current time.
- **Updated findings.** GuardDuty updates a finding when it sees the same activity again. Each update fires again.
- **Late findings.** Each poll reads again the `lookback` period before the previous poll (default `PT1H`, at most `P1D`). Findings already reported do not fire twice.
- **Many findings.** An execution gets at most `maxResults` findings (default 50). The next polls report the others.
- **State.** The findings already reported are saved in the namespace KV store. If reading GuardDuty or storing the findings fails, the next poll reports them again. Set `stateKey` to keep the state when you rename the flow or the trigger.
