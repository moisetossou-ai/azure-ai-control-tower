// deploy/finops-workers-rbac.bicep
// Moindre privilège Zero-Trust : autorise uniquement app-tourcontrole et job-tourcontrole-finops
// à démarrer (/start) et arrêter (/stop -> 0 réplica, 0 €/h) worker-simulateur et worker-agent-ia.

param webAppName string = 'app-tourcontrole'
param simulatorWorkerName string = 'worker-simulateur'
param agentWorkerName string = 'worker-agent-ia'
param finopsJobName string = 'job-tourcontrole-finops'
param enableFinopsJobRbac bool = true

@description('Principal ID SystemAssigned actuel de app-tourcontrole (évite RoleAssignmentUpdateNotPermitted après recréation).')
param webAppPrincipalId string = ''

@description('Principal ID SystemAssigned actuel de job-tourcontrole-finops (évite RoleAssignmentUpdateNotPermitted après recréation).')
param finopsJobPrincipalId string = ''

var contributorRoleDefinitionId = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'b24988ac-6180-42a0-ab88-20f7382dd24c')
var finopsJobResourceId = resourceId('Microsoft.App/jobs', finopsJobName)

resource webApp 'Microsoft.App/containerApps@2024-03-01' existing = {
  name: webAppName
}

resource workerSim 'Microsoft.App/containerApps@2024-03-01' existing = {
  name: simulatorWorkerName
}

resource workerAgent 'Microsoft.App/containerApps@2024-03-01' existing = {
  name: agentWorkerName
}

resource finopsJob 'Microsoft.App/jobs@2024-03-01' existing = if (enableFinopsJobRbac) {
  name: finopsJobName
}

resource rbacWebOnSim 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: !empty(webAppPrincipalId)
    ? guid(workerSim.id, webApp.id, 'Contributor-FinOps-StartStop', webAppPrincipalId)
    : guid(workerSim.id, webApp.id, 'Contributor-FinOps-StartStop')
  scope: workerSim
  properties: {
    roleDefinitionId: contributorRoleDefinitionId
    principalId: !empty(webAppPrincipalId) ? webAppPrincipalId : webApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource rbacWebOnAgent 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: !empty(webAppPrincipalId)
    ? guid(workerAgent.id, webApp.id, 'Contributor-FinOps-StartStop', webAppPrincipalId)
    : guid(workerAgent.id, webApp.id, 'Contributor-FinOps-StartStop')
  scope: workerAgent
  properties: {
    roleDefinitionId: contributorRoleDefinitionId
    principalId: !empty(webAppPrincipalId) ? webAppPrincipalId : webApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource rbacJobOnSim 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (enableFinopsJobRbac) {
  name: !empty(finopsJobPrincipalId)
    ? guid(workerSim.id, finopsJobResourceId, 'Contributor-FinOps-WatchdogStop', finopsJobPrincipalId)
    : guid(workerSim.id, finopsJobResourceId, 'Contributor-FinOps-WatchdogStop')
  scope: workerSim
  properties: {
    roleDefinitionId: contributorRoleDefinitionId
    principalId: !empty(finopsJobPrincipalId) ? finopsJobPrincipalId : finopsJob.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource rbacJobOnAgent 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (enableFinopsJobRbac) {
  name: !empty(finopsJobPrincipalId)
    ? guid(workerAgent.id, finopsJobResourceId, 'Contributor-FinOps-WatchdogStop', finopsJobPrincipalId)
    : guid(workerAgent.id, finopsJobResourceId, 'Contributor-FinOps-WatchdogStop')
  scope: workerAgent
  properties: {
    roleDefinitionId: contributorRoleDefinitionId
    principalId: !empty(finopsJobPrincipalId) ? finopsJobPrincipalId : finopsJob.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource rbacWebOnSelf 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: !empty(webAppPrincipalId)
    ? guid(webApp.id, 'Contributor-FinOps-WebScaleToZero', webAppPrincipalId)
    : guid(webApp.id, 'Contributor-FinOps-WebScaleToZero')
  scope: webApp
  properties: {
    roleDefinitionId: contributorRoleDefinitionId
    principalId: !empty(webAppPrincipalId) ? webAppPrincipalId : webApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}
