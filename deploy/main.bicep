@description('Préfixe standard des ressources (ex. tourcontrole)')
param appName string = 'tourcontrole'

@description('Région Azure pour le déploiement')
param location string = resourceGroup().location

@description('Image Docker du conteneur Tour de Contrôle')
param containerImage string = 'mcr.microsoft.com/azuredocs/containerapps-helloworld:latest'

@description('Serveur ACR privé (ex. acrtourcontrole123456.azurecr.io)')
param acrServer string = ''

@description('Utilisateur Admin ACR (optionnel si image publique ou Managed Identity AcrPull)')
param acrUsername string = ''

@secure()
@description('Mot de passe Admin ACR (optionnel si image publique ou Managed Identity AcrPull)')
param acrPassword string = ''

@description('Client ID pour Microsoft Entra ID (MSAL)')
param entraClientId string = ''

@description('Tenant ID pour Microsoft Entra ID (MSAL)')
param entraTenantId string = ''

@description('Object ID Entra ID de l installateur initial (verrouillage Admin.All Zero-Race)')
param adminUserObjectId string = ''

@description('UPN / Email Entra ID de l installateur initial (optionnel)')
param adminUserUpn string = ''

@description('Origines CORS autorisées séparées par virgule (vide = same-origin dynamique)')
param allowedOrigins string = ''

@description('Active le provisionnement de l extension Microsoft Fabric & Event Hubs (false par défaut pour démarrer à coût minimal et activer Fabric à la demande depuis Règles & Paramètres)')
param enableFabric bool = false

@allowed([
  'Basic'
  'Standard'
])
@description('SKU Azure Event Hubs (Standard requis pour Consumer Group dédié fabric-eventstream ; Basic supporte uniquement $Default)')
param eventHubSku string = 'Standard'

@allowed([
  'CLIENT_SHARED'
  'DEDICATED_TEST'
])
@description('Gouvernance Capacité Fabric (CLIENT_SHARED = Jamais suspendue | DEDICATED_TEST = Auto-Pause F2 si seul workspace)')
param fabricCapacityMode string = 'DEDICATED_TEST'

@description('Nom de la capacité Microsoft Fabric')
param fabricCapacityName string = 'fctourcontroleprod'

@description('Nom de l espace de travail Microsoft Fabric dédié')
param fabricWorkspaceName string = 'ws-tourcontrole-prod-telemetry'

@description('Nom de l Eventstream Microsoft Fabric')
param fabricEventstreamName string = 'es-fleet-telemetry'

var uniqueSuffix = substring(uniqueString(subscription().subscriptionId, resourceGroup().id), 0, 6)
var cosmosAccountName = 'cosmos-${appName}-${uniqueSuffix}'
var mapsAccountName = 'maps-${appName}-${uniqueSuffix}'
var databaseName = 'TourDeControleDB'
var containerName = 'production_state'
var logAnalyticsName = 'law-${appName}-${uniqueSuffix}'
var appInsightsName = 'appi-${appName}-${uniqueSuffix}'
var environmentName = 'cae-${appName}-${uniqueSuffix}'
var containerAppName = 'app-${appName}'
var keyVaultName = 'kv-${take(appName, 8)}-${uniqueSuffix}'
var eventHubNamespaceName = 'evhns-${appName}-${uniqueSuffix}'
var eventHubName = 'fleet-telemetry'

var usePrivateRegistry = !empty(acrServer) && !empty(acrUsername) && !empty(acrPassword)
var allowInitialBootstrap = 'false'

// 1. Azure Cosmos DB (NoSQL, Serverless + Continuous7Days gratuit pour Mirroring OneLake)
resource cosmosAccount 'Microsoft.DocumentDB/databaseAccounts@2024-05-15' = {
  name: cosmosAccountName
  location: location
  kind: 'GlobalDocumentDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    minimalTlsVersion: 'Tls12'
    publicNetworkAccess: 'Enabled'
    consistencyPolicy: {
      defaultConsistencyLevel: 'Session'
    }
    backupPolicy: {
      type: 'Continuous'
      continuousModeProperties: {
        tier: 'Continuous7Days'
      }
    }
    capabilities: [
      {
        name: 'EnableServerless'
      }
    ]
    locations: [
      {
        locationName: location
        failoverPriority: 0
        isZoneRedundant: false
      }
    ]
  }
}

resource cosmosDatabase 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-05-15' = {
  parent: cosmosAccount
  name: databaseName
  properties: {
    resource: {
      id: databaseName
    }
  }
}

resource cosmosStateContainer 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-05-15' = {
  parent: cosmosDatabase
  name: containerName
  properties: {
    resource: {
      id: containerName
      defaultTtl: -1
      partitionKey: {
        paths: [
          '/id'
        ]
        kind: 'Hash'
      }
    }
  }
}

// 1b. Azure Maps (Routage Poids Lourd & Trafic Live)
resource azureMaps 'Microsoft.Maps/accounts@2023-06-01' = {
  name: mapsAccountName
  location: 'global'
  sku: {
    name: 'G2'
  }
  kind: 'Gen2'
  properties: {
    disableLocalAuth: false
  }
}

// 1c. Azure Event Hubs (Conditionnel : déployé uniquement si enableFabric == true)
resource eventHubNamespace 'Microsoft.EventHub/namespaces@2024-01-01' = if (enableFabric) {
  name: eventHubNamespaceName
  location: location
  sku: {
    name: eventHubSku
    tier: eventHubSku
    capacity: 1
  }
  properties: {
    minimumTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
    disableLocalAuth: false
    isAutoInflateEnabled: false
  }
}

resource eventHub 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = if (enableFabric) {
  parent: eventHubNamespace
  name: eventHubName
  properties: {
    messageRetentionInDays: 1
    partitionCount: 2
  }
}

resource eventHubAuthRule 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2024-01-01' = if (enableFabric) {
  parent: eventHub
  name: 'app-send-listen'
  properties: {
    rights: [
      'Listen'
      'Send'
    ]
  }
}

// 2. Log Analytics, Application Insights & Container Apps Environment
resource logAnalytics 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: logAnalyticsName
  location: location
  properties: {
    sku: {
      name: 'PerGB2018'
    }
    retentionInDays: 30
  }
}

resource appInsights 'Microsoft.Insights/components@2020-02-02' = {
  name: appInsightsName
  location: location
  kind: 'web'
  properties: {
    Application_Type: 'web'
    WorkspaceResourceId: logAnalytics.id
  }
}

resource environment 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: environmentName
  location: location
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: logAnalytics.properties.customerId
        sharedKey: logAnalytics.listKeys().primarySharedKey
      }
    }
  }
}

// 2b. Azure Key Vault (Coffre-fort Zero-Trust RBAC)
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
    publicNetworkAccess: 'Enabled'
    networkAcls: {
      defaultAction: 'Allow'
      bypass: 'AzureServices'
    }
  }
}

resource kvSecretCosmos 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'cosmos-key'
  properties: {
    value: cosmosAccount.listKeys().primaryMasterKey
  }
}

resource kvSecretMaps 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'azure-maps-key'
  properties: {
    value: azureMaps.listKeys().primaryKey
  }
}

resource kvSecretEventHub 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = if (enableFabric) {
  parent: keyVault
  name: 'eventhub-connection-string'
  properties: {
    value: eventHubAuthRule!.listKeys().primaryConnectionString
  }
}

resource kvSecretAppInsights 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: keyVault
  name: 'appinsights-connection-string'
  properties: {
    value: appInsights.properties.ConnectionString
  }
}

var baseSecrets = [
  {
    name: 'cosmos-key'
    value: cosmosAccount.listKeys().primaryMasterKey
  }
  {
    name: 'azure-maps-key'
    value: azureMaps.listKeys().primaryKey
  }
  {
    name: 'appinsights-connection-string'
    value: appInsights.properties.ConnectionString
  }
]

var fabricSecrets = enableFabric ? [
  {
    name: 'eventhub-connection-string'
    value: eventHubAuthRule!.listKeys().primaryConnectionString
  }
] : []

var registrySecrets = usePrivateRegistry ? [
  {
    name: 'acr-password'
    value: acrPassword
  }
] : []

var baseEnvVars = [
  {
    name: 'ENVIRONMENT'
    value: 'production'
  }
  {
    name: 'ZERO_CDN_AUTO_BOOTSTRAP'
    value: 'false'
  }
  {
    name: 'CSP_STRICT_SELF_HOSTED'
    value: 'true'
  }
  {
    name: 'OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT'
    value: 'false'
  }
  {
    name: 'COSMOS_ENDPOINT'
    value: cosmosAccount.properties.documentEndpoint
  }
  {
    name: 'COSMOS_KEY'
    secretRef: 'cosmos-key'
  }
  {
    name: 'COSMOS_DATABASE'
    value: databaseName
  }
  {
    name: 'COSMOS_CONTAINER'
    value: containerName
  }
  {
    name: 'ENTRA_CLIENT_ID'
    value: entraClientId
  }
  {
    name: 'ENTRA_TENANT_ID'
    value: entraTenantId
  }
  {
    name: 'ADMIN_USER_OBJECT_ID'
    value: adminUserObjectId
  }
  {
    name: 'ADMIN_USER_UPN'
    value: adminUserUpn
  }
  {
    name: 'ALLOW_INITIAL_ADMIN_BOOTSTRAP'
    value: allowInitialBootstrap
  }
  {
    name: 'ALLOWED_ORIGINS'
    value: allowedOrigins
  }
  {
    name: 'AZURE_MAPS_SUBSCRIPTION_KEY'
    secretRef: 'azure-maps-key'
  }
  {
    name: 'FABRIC_ENABLED'
    value: enableFabric ? 'true' : 'false'
  }
  {
    name: 'KEY_VAULT_URI'
    value: keyVault.properties.vaultUri
  }
  {
    name: 'APPLICATIONINSIGHTS_CONNECTION_STRING'
    secretRef: 'appinsights-connection-string'
  }
  {
    name: 'AZURE_SUBSCRIPTION_ID'
    value: subscription().subscriptionId
  }
  {
    name: 'AZURE_RESOURCE_GROUP'
    value: resourceGroup().name
  }
  {
    name: 'FABRIC_CAPACITY_MODE'
    value: fabricCapacityMode
  }
  {
    name: 'FABRIC_CAPACITY_NAME'
    value: fabricCapacityName
  }
  {
    name: 'FABRIC_WORKSPACE_NAME'
    value: fabricWorkspaceName
  }
  {
    name: 'FABRIC_EVENTSTREAM_NAME'
    value: fabricEventstreamName
  }
]

// Aucun secret en clair : référence stricte à 'eventhub-connection-string' si enableFabric est activé
var fabricEnvVars = enableFabric ? [
  {
    name: 'EVENTHUB_CONNECTION_STRING'
    secretRef: 'eventhub-connection-string'
  }
  {
    name: 'EVENTHUB_NAMESPACE'
    value: eventHubNamespace!.name
  }
  {
    name: 'EVENTHUB_NAME'
    value: eventHub!.name
  }
] : [
  {
    name: 'EVENTHUB_NAMESPACE'
    value: ''
  }
  {
    name: 'EVENTHUB_NAME'
    value: ''
  }
]

// 3. Container App Principale (avec Identité Managée SystemAssigned, HTTPS forcé & Scale-to-Zero FinOps)
resource containerApp 'Microsoft.App/containerApps@2024-03-01' = {
  name: containerAppName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    managedEnvironmentId: environment.id
    configuration: {
      ingress: {
        external: true
        allowInsecure: false
        targetPort: 8000
        transport: 'auto'
      }
      registries: usePrivateRegistry ? [
        {
          server: acrServer
          username: acrUsername
          passwordSecretRef: 'acr-password'
        }
      ] : []
      secrets: concat(baseSecrets, fabricSecrets, registrySecrets)
    }
    template: {
      containers: [
        {
          name: 'backend'
          image: containerImage
          resources: {
            cpu: json('0.5')
            memory: '1.0Gi'
          }
          probes: [
            {
              type: 'Startup'
              httpGet: {
                path: '/health'
                port: 8000
              }
              initialDelaySeconds: 3
              periodSeconds: 5
              failureThreshold: 18
            }
            {
              type: 'Liveness'
              httpGet: {
                path: '/health'
                port: 8000
              }
              initialDelaySeconds: 15
              periodSeconds: 30
              failureThreshold: 3
            }
          ]
          env: concat(baseEnvVars, fabricEnvVars)
        }
      ]
      scale: {
        minReplicas: 0
        maxReplicas: 2
      }
    }
  }
}

// Attribution RBAC : Key Vault Secrets User pour l'identité managée du conteneur
resource kvSecretsUserRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, containerApp.id, '4633458b-17de-408a-b874-0445c86b69e6')
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '4633458b-17de-408a-b874-0445c86b69e6')
    principalId: containerApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// Attribution RBAC : Cosmos DB Built-in Data Contributor (00000000-0000-0000-0000-000000000002) pour l'identité managée
resource cosmosDataContributorRole 'Microsoft.DocumentDB/databaseAccounts/sqlRoleAssignments@2024-05-15' = {
  parent: cosmosAccount
  name: guid(cosmosAccount.id, containerApp.id, '00000000-0000-0000-0000-000000000002')
  properties: {
    roleDefinitionId: '${cosmosAccount.id}/sqlRoleDefinitions/00000000-0000-0000-0000-000000000002'
    principalId: containerApp.identity.principalId
    scope: cosmosAccount.id
  }
}

output appUrl string = 'https://${containerApp.properties.configuration.ingress.fqdn}'
output cosmosEndpoint string = cosmosAccount.properties.documentEndpoint
output mapsAccountName string = azureMaps.name
output keyVaultName string = keyVault.name
output keyVaultUri string = keyVault.properties.vaultUri
output fabricEnabled bool = enableFabric
output eventHubNamespaceName string = enableFabric ? eventHubNamespace!.name : ''
output eventHubName string = enableFabric ? eventHub!.name : ''
output appInsightsName string = appInsights.name
