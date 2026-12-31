---
title: Data Factory: CI/CD and monitoring
level: advanced
minutes: 40
summary: Move Data Factory changes safely from development to production, and find out about failures before your users do.
---

## The problem

Two engineers edit the same factory. One changes the payments pipeline and presses Publish on Friday afternoon. The other had a half-finished test in the same factory, and it goes out too. On Saturday the payments load writes to the test folder. Nobody sees it until Monday, because nobody gets an alert for a run that succeeds in the wrong place.

There are two separate gaps here. Changes reach production without review, and production has no watchers. **CI/CD** (continuous integration and continuous delivery) closes the first: every change goes through the same tested path. **Monitoring** closes the second.

## Three factories, one repository

You need a development, a test and a production factory. Only the **development** factory is connected to Git. The other two receive finished deployments and are never edited by hand.

```flow
{"title":"How a change reaches production","nodes":[{"id":"br","label":"Feature branch","col":0,"row":0,"detail":"Each engineer works in their own branch in ADF Studio and tests with Debug."},{"id":"pr","label":"Pull request","col":1,"row":0,"detail":"A colleague reads the JSON difference. Pushing straight to `main` is blocked."},{"id":"bld","label":"Build","col":2,"row":0,"detail":"The npm package `@microsoft/azure-data-factory-utilities` **validates** everything and **exports** an ARM template."},{"id":"tst","label":"Test factory","col":3,"row":0,"detail":"The template is deployed with test parameters. Triggers are stopped first and started afterwards."},{"id":"ok","label":"Approval","col":4,"row":0,"detail":"A person confirms that the test runs were good."},{"id":"prd","label":"Production factory","col":5,"row":0,"detail":"The **same** template, with production parameters. Nothing is rebuilt between test and production."}],"edges":[["br","pr","push"],["pr","bld","merge"],["bld","tst","deploy"],["tst","ok","check"],["ok","prd","deploy"]]}
```

An **ARM template** is a JSON file that describes Azure resources. Azure Resource Manager reads it and creates or updates them.

There are two supported ways to produce it:

- **Classic**: someone presses Publish in Studio. It writes the template to a branch called `adf_publish`, and the release starts from there. It depends on a person clicking.
- **Automated**: a build runs the npm package on every merge. No clicking. Prefer this one for new projects.

## The build

The repository needs a small `package.json`:

```json
{
  "scripts": {
    "build": "node node_modules/@microsoft/azure-data-factory-utilities/lib/index"
  },
  "dependencies": {
    "@microsoft/azure-data-factory-utilities": "^1.0.0"
  }
}
```

And an Azure Pipelines file. Microsoft's guide asks for Node.js 20. Here `adf/` is the Git root folder set in the factory, and `build/` holds `package.json`:

```yaml
trigger:
  - main

pool:
  vmImage: ubuntu-latest

variables:
  factoryId: /subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-brewbox-dev/providers/Microsoft.DataFactory/factories/adf-brewbox-dev

steps:
  - task: UseNode@1
    inputs:
      version: '20.x'

  - task: Npm@1
    displayName: Install
    inputs:
      command: install
      workingDir: $(Build.Repository.LocalPath)/build

  - task: Npm@1
    displayName: Validate and export the template
    inputs:
      command: custom
      workingDir: $(Build.Repository.LocalPath)/build
      customCommand: 'run build export $(Build.Repository.LocalPath)/adf $(factoryId) "ArmTemplate"'

  - task: PublishPipelineArtifact@1
    inputs:
      targetPath: $(Build.Repository.LocalPath)/build/ArmTemplate
      artifact: ArmTemplates
```

`export` also validates, so a broken reference fails the build instead of production.

## The deployment

Azure cannot update a trigger while it is running. So each deployment has three moves: stop triggers, deploy, start triggers. Microsoft supplies a script for the first and last.

```yaml
  - task: AzurePowerShell@5
    displayName: Stop triggers
    inputs:
      azureSubscription: sc-brewbox-test        # a service connection
      scriptType: FilePath
      scriptPath: $(Pipeline.Workspace)/ArmTemplates/PrePostDeploymentScript.ps1
      scriptArguments: >-
        -armTemplate "$(Pipeline.Workspace)/ArmTemplates/ARMTemplateForFactory.json"
        -ResourceGroupName rg-brewbox-test
        -DataFactoryName adf-brewbox-test
        -predeployment $true
        -deleteDeployment $false
      azurePowerShellVersion: LatestVersion
      pwsh: true

  - task: AzureCLI@2
    displayName: Deploy the factory
    inputs:
      azureSubscription: sc-brewbox-test
      scriptType: bash
      scriptLocation: inlineScript
      inlineScript: |
        az deployment group create \
          --resource-group rg-brewbox-test \
          --mode Incremental \
          --template-file "$(Pipeline.Workspace)/ArmTemplates/ARMTemplateForFactory.json" \
          --parameters factoryName=adf-brewbox-test \
                       ls_lake_properties_typeProperties_url=https://stbrewboxtest.dfs.core.windows.net
```

Then run the script again with `-predeployment $false -deleteDeployment $true`. That starts the triggers and removes pipelines that no longer exist in the template. The last part matters, because an ARM deployment in incremental mode never deletes anything.

> **Warning:** Never use `--mode Complete` on a shared resource group. It deletes every resource that is not in the template, including your storage account.

## What differs between environments

The template must be identical. Only parameters change.

| Differs | How to handle it |
| --- | --- |
| Storage and server addresses | Template parameters, as above |
| Passwords | One Key Vault per environment with the **same secret names**. Only the vault address changes |
| Business settings, such as "send emails" | Global parameters of the factory |
| Half-finished features | A feature flag: a global parameter tested by an If Condition |
| Permissions | Each factory has its own managed identity, with roles in its own environment |

If a property is missing from the template's parameters, add it to `arm-template-parameters-definition.json` in the root of the repository. An ARM template can have at most 256 parameters, so very large factories sometimes need splitting.

Know one hard limit: you cannot publish only some of your changes. Whatever is in `main` goes out together. Small, frequent merges make that harmless.

## Watching it run

Studio's Monitor page is good for looking. It is not good enough on its own, because Data Factory keeps run history for only **45 days** and nobody watches a page at night. Send the logs to a **Log Analytics workspace**, where you can query them for longer and build alerts.

```bash
FACTORY=$(az resource show -g rg-brewbox-prod -n adf-brewbox-prod \
  --resource-type "Microsoft.DataFactory/factories" --query id -o tsv)
WORKSPACE=$(az monitor log-analytics workspace show \
  -g rg-brewbox-prod -n log-brewbox-prod --query id -o tsv)

az monitor diagnostic-settings create \
  --name send-to-log-analytics \
  --resource "$FACTORY" \
  --workspace "$WORKSPACE" \
  --export-to-resource-specific true \
  --logs '[{"category":"PipelineRuns","enabled":true},
           {"category":"ActivityRuns","enabled":true},
           {"category":"TriggerRuns","enabled":true}]' \
  --metrics '[{"category":"AllMetrics","enabled":true}]'
```

The option `--export-to-resource-specific` creates clean tables, `ADFPipelineRun`, `ADFActivityRun` and `ADFTriggerRun`, instead of one wide shared table.

You query them with **KQL**, the Kusto Query Language. Read it from top to bottom: each `|` passes the rows to the next step.

```kusto
// Which activities failed in the last day, and why?
ADFActivityRun
| where TimeGenerated > ago(1d)
| where Status == "Failed"
| project TimeGenerated, PipelineName, ActivityName, ErrorCode, ErrorMessage, PipelineRunId
| order by TimeGenerated desc
```

```kusto
// Which pipelines are much slower than usual?
let history = ADFPipelineRun
    | where TimeGenerated between (ago(30d) .. ago(1d)) and Status == "Succeeded"
    | summarize usual_min = percentile(datetime_diff("second", End, Start) / 60.0, 50) by PipelineName;
ADFPipelineRun
| where TimeGenerated > ago(1d) and Status == "Succeeded"
| extend minutes = datetime_diff("second", End, Start) / 60.0
| join kind=inner history on PipelineName
| where minutes > usual_min * 2
| project PipelineName, RunId, minutes, usual_min
```

The most dangerous failure is a run that **never started**: a stopped trigger makes no error at all. Check for silence:

```kusto
// Expected daily pipelines with no success in 26 hours
let expected = datatable(PipelineName:string) ["pl_copy_all", "pl_daily_sales"];
expected
| join kind=leftanti (
    ADFPipelineRun
    | where TimeGenerated > ago(26h) and Status == "Succeeded"
    | distinct PipelineName
) on PipelineName
```

Turn it into an alert that emails or messages the on-call person through an **action group**:

```bash
az monitor scheduled-query create \
  --name missing-daily-load \
  --resource-group rg-brewbox-prod \
  --scopes "$WORKSPACE" \
  --condition "count 'Missing' > 0" \
  --condition-query Missing='let expected = datatable(PipelineName:string) ["pl_copy_all"]; expected | join kind=leftanti (ADFPipelineRun | where TimeGenerated > ago(26h) and Status == "Succeeded" | distinct PipelineName) on PipelineName' \
  --evaluation-frequency 1h \
  --window-size 48h \
  --severity 2 \
  --action-groups "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-brewbox-prod/providers/Microsoft.Insights/actionGroups/ag-data-oncall"
```

```steps
{"title":"Handling a failed run at 3 a.m.","steps":[{"title":"Read the alert","text":"Pipeline, activity, error and run ID should be in the message. If not, improve the alert tomorrow."},{"title":"Temporary or permanent?","text":"A timeout or a throttling error may pass on a rerun. A login failure or missing column will not."},{"title":"Check what is downstream","text":"Is a report about to read half-loaded data? Pause it if you can."},{"title":"Rerun from the failed activity","text":"This is safe only if the steps can be repeated without creating duplicates."},{"title":"Write down the cause","text":"A short note: what happened, what fixed it, what would prevent it."}]}
```

## In production

- **Alert on what someone will act on.** Ten alerts for one broken source hide the eleventh, which matters. Alert at pipeline level and keep activity detail for the investigation.
- **Hotfix path.** When production must change today and `main` has unfinished work, branch from the commit that is in production, fix it, build and deploy that. Then merge the fix back.
- **Self-hosted IR nodes** need watching too: CPU, free memory and version. Run two nodes so that one can be patched.
- **Fabric differs.** In Fabric you connect a workspace to Git and promote it with deployment pipelines, with variable libraries for the values that change. There is no Publish step.

See [CI/CD for data](#/07-orchestration-quality/08-cicd) for the ideas that apply to any tool.

## Common mistakes

- **Git on every factory.** Symptom: production differs from test and nobody knows why. Fix: connect only development.
- **Triggers not stopped.** Symptom: the deployment fails with an error about an active trigger. Fix: run the pre-deployment script.
- **Triggers not restarted.** Symptom: the deployment is green, and nothing runs that night. Fix: run the post-deployment script and keep the "missing load" alert.
- **Deleted pipelines still exist.** Symptom: an old pipeline keeps running in production. Fix: use the script's clean-up, because incremental deployments do not delete.
- **Relying on 45 days of history.** Symptom: you cannot answer an auditor's question about last quarter. Fix: send logs to Log Analytics or storage.

## Practice

```exercise
{"task":"Write a KQL query that shows, per pipeline and day for the last 14 days, the number of runs and the percentage that failed.","hint":"countif(Status == \"Failed\") inside summarize, and bin(TimeGenerated, 1d). Exclude runs that are still in progress.","solution":"ADFPipelineRun\n| where TimeGenerated > ago(14d)\n| where Status in (\"Succeeded\", \"Failed\")\n| summarize runs = count(), failed = countif(Status == \"Failed\")\n    by PipelineName, day = bin(TimeGenerated, 1d)\n| extend failed_pct = round(100.0 * failed / runs, 1)\n| order by day desc, failed_pct desc","lang":"kusto"}
```

```exercise
{"task":"A teammate stores the production SQL password as an ARM parameter in the release definition. Describe a better design in three or four sentences.","hint":"What should differ between environments: the secret's value, or the vault's address?","solution":"Best: remove the password and let the factory's managed identity sign in to Azure SQL.\nIf a password is unavoidable, keep it in a Key Vault per environment, with the same secret name everywhere.\nThe linked service refers to the secret by name, and only the vault URL is an ARM parameter.\nThe production factory's identity gets Key Vault Secrets User on the production vault, and developers do not.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"Which factories should be connected to Git?","options":["All three","Only development","Only production"],"answer":1,"why":"Test and production receive deployments. If they also had Git, someone could change them outside the reviewed path."},{"q":"Why are triggers stopped before a deployment?","options":["An active trigger cannot be updated","It makes the deployment cheaper","ARM deletes running triggers"],"answer":0,"why":"Azure rejects changes to a started trigger. ARM in incremental mode does not delete things."},{"q":"What does the npm package `@microsoft/azure-data-factory-utilities` do?","options":["Runs pipelines locally","Copies data between factories","Validates resources and exports an ARM template"],"answer":2,"why":"It replaces the Publish button in the build. It does not execute pipelines."},{"q":"A trigger was left stopped after a release. Which alert catches it?","options":["Alert on failed pipeline runs","Alert on activity errors","Alert on high CPU","Alert when an expected pipeline has no recent success"],"answer":3,"why":"Nothing ran, so nothing failed. Only a check for missing success sees it."},{"q":"How long does Data Factory itself keep pipeline run data?","options":["45 days","7 days","For ever"],"answer":0,"why":"45 days. Route the logs elsewhere to keep them longer."}]
```

```cards
[{"q":"adf_publish","a":"The branch that receives ARM templates when someone presses Publish in Studio."},{"q":"Incremental versus Complete deployment mode","a":"Incremental adds and updates. Complete also deletes what is not in the template."},{"q":"Three moves of an ADF deployment","a":"Stop triggers, deploy the template, start triggers and clean up."},{"q":"KQL pipe |","a":"Passes the rows of one step to the next, read from top to bottom."},{"q":"leftanti join","a":"Keeps rows from the left that have no match on the right. Good for finding what is missing."},{"q":"Can you publish only one pipeline?","a":"No. ADF publishes all changes together."}]
```

## Sources

- [CI/CD in Azure Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery)
- [Automated publishing with the npm package](https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery-improvements)
- [Pre- and post-deployment script](https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery-sample-script)
- [Monitor Azure Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/monitor-data-factory)
- [ADFPipelineRun table](https://learn.microsoft.com/en-us/azure/azure-monitor/reference/tables/adfpipelinerun)
