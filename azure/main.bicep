targetScope = 'resourceGroup'

@description('Globally unique, lowercase storage account name (3–24 characters).')
@minLength(3)
@maxLength(24)
param storageAccountName string

@description('ADLS Gen2 filesystem/container name.')
param filesystemName string = 'banking-lake'

@description('Name for the lightweight Azure Data Factory resource.')
param dataFactoryName string = 'adf${uniqueString(resourceGroup().id)}'

@description('Azure region for the storage and vault resources.')
param location string = resourceGroup().location

@description('Optional signed-in user or service principal object ID to grant scoped data access.')
param principalObjectId string = ''

@allowed([
  'User'
  'ServicePrincipal'
  'Group'
])
param principalType string = 'User'

resource lake 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    accessTier: 'Hot'
    isHnsEnabled: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    supportsHttpsTrafficOnly: true
    minimumTlsVersion: 'TLS1_2'
    publicNetworkAccess: 'Enabled'
  }
}

resource lakeFilesystem 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  name: '${lake.name}/default/${filesystemName}'
  properties: {
    publicAccess: 'None'
  }
}

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: take('kv${uniqueString(resourceGroup().id)}', 24)
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    enableRbacAuthorization: true
    enablePurgeProtection: true
    publicNetworkAccess: 'Enabled'
    softDeleteRetentionInDays: 7
  }
}

resource factory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: dataFactoryName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {}
}

resource adlsLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_adls_banking'
  properties: {
    type: 'AzureBlobFS'
    typeProperties: {
      url: 'https://${lake.name}.dfs.core.windows.net'
    }
  }
}

var storageBlobDataContributor = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')
resource factoryLakeAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(lake.id, factory.id, storageBlobDataContributor)
  scope: lake
  properties: {
    roleDefinitionId: storageBlobDataContributor
    principalId: factory.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource lakeAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(principalObjectId)) {
  name: guid(lake.id, principalObjectId, storageBlobDataContributor)
  scope: lake
  properties: {
    roleDefinitionId: storageBlobDataContributor
    principalId: principalObjectId
    principalType: principalType
  }
}

output storageAccountName string = lake.name
output filesystemName string = filesystemName
output keyVaultName string = vault.name
output dfsEndpoint string = 'https://${lake.name}.dfs.core.windows.net'
output dataFactoryName string = factory.name
