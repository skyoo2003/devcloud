# Evaluation against AWS

AWS publishes the
[AWS Emulator Evaluation Suite](https://github.com/aws/aws-emulator-evaluation-suite),
a set of requests with the answers AWS gave. CI replays all of them against DevCloud
and counts the steps whose answer matches. Unlike the tiers in
[coverage.md](coverage.md), this measure was not chosen by DevCloud.

<!-- results -->
| Service | Steps that match AWS | Share |
|---|---|---|
| **all** | 50,363 of 151,007 | 33% |
| abuse-signal | 5 of 23 | 22% |
| accessanalyzer | 20 of 85 | 24% |
| account | 9 of 38 | 24% |
| acm-pca | 83 of 271 | 31% |
| acm | 276 of 653 | 42% |
| agent-discovery | 7 of 17 | 41% |
| agent-registry-control | 0 of 133 | 0% |
| agent-registry | 0 of 49 | 0% |
| aiops | 7 of 30 | 23% |
| amp | 0 of 49 | 0% |
| amplify | 38 of 120 | 32% |
| amplifybackend | 4 of 45 | 9% |
| amplifygen3 | 189 of 579 | 33% |
| amplifyuibuilder | 30 of 138 | 22% |
| apigateway | 38 of 2,602 | 1% |
| apigatewaymanagementapi | 27 of 47 | 57% |
| apigatewayv2 | 371 of 1,505 | 25% |
| apiportal | 10 of 185 | 5% |
| appconfig | 468 of 1,221 | 38% |
| appconfigdata | 74 of 153 | 48% |
| appfabric | 0 of 53 | 0% |
| appflow | 44 of 106 | 42% |
| appintegrations | 13 of 53 | 25% |
| application-autoscaling | 158 of 373 | 42% |
| application-insights | 22 of 79 | 28% |
| application-signals | 9 of 62 | 15% |
| appstream | 30 of 150 | 20% |
| appsync | 482 of 1,498 | 32% |
| arc-region-switch | 10 of 17 | 59% |
| arc-zonal-shift | 13 of 41 | 32% |
| artifact | 2 of 31 | 6% |
| assurance | 24 of 975 | 2% |
| athena | 611 of 1,174 | 52% |
| autoscaling-plans | 22 of 49 | 45% |
| autoscaling | 769 of 2,324 | 33% |
| b2bi | 9 of 67 | 13% |
| backup-external | 4 of 64 | 6% |
| backup-gateway | 6 of 65 | 9% |
| backup | 190 of 664 | 29% |
| backupsearch | 3 of 36 | 8% |
| batch | 146 of 358 | 41% |
| bcm-dashboards | 9 of 49 | 18% |
| bcm-data-exports | 28 of 83 | 34% |
| bcm-pricing-calculator | 3 of 41 | 7% |
| bcm-recommended-actions | 0 of 6 | 0% |
| bedrock-agent-runtime | 0 of 293 | 0% |
| bedrock-agent | 37 of 239 | 15% |
| bedrock-agentcore-control | 97 of 1,019 | 10% |
| bedrock-agentcore | 108 of 688 | 16% |
| bedrock-data-automation-runtime | 13 of 42 | 31% |
| bedrock-data-automation | 0 of 70 | 0% |
| bedrock-runtime | 8 of 96 | 8% |
| bedrock | 60 of 768 | 8% |
| billing | 0 of 32 | 0% |
| billingconductor | 0 of 24 | 0% |
| braket | 7 of 39 | 18% |
| budgets | 55 of 106 | 52% |
| ce | 23 of 194 | 12% |
| chatbot | 27 of 67 | 40% |
| chime-sdk-identity | 0 of 17 | 0% |
| chime-sdk-media-pipelines | 11 of 55 | 20% |
| chime-sdk-meetings | 13 of 98 | 13% |
| chime-sdk-messaging | 7 of 266 | 3% |
| chime-sdk-voice | 32 of 228 | 14% |
| cleanrooms | 261 of 761 | 34% |
| cleanroomsml | 27 of 101 | 27% |
| cloudcontrol | 48 of 261 | 18% |
| cloudextensions | 5 of 112 | 4% |
| cloudformation | 554 of 3,790 | 15% |
| cloudfront-keyvaluestore | 0 of 102 | 0% |
| cloudfront | 303 of 1,874 | 16% |
| cloudhsmv2 | 11 of 30 | 37% |
| cloudtrail-data | 1 of 26 | 4% |
| cloudtrail | 227 of 678 | 33% |
| cloudwatch-events | 3 of 9 | 33% |
| cloudwatch | 478 of 1,331 | 36% |
| cloudwatchomni | 75 of 385 | 19% |
| codeartifact | 291 of 1,290 | 23% |
| codebuild | 288 of 674 | 43% |
| codecommit | 359 of 1,216 | 30% |
| codeconnections | 15 of 69 | 22% |
| codedeploy | 584 of 1,162 | 50% |
| codeguruprofiler | 6 of 86 | 7% |
| codepipeline | 251 of 746 | 34% |
| codestar-connections | 45 of 98 | 46% |
| codestar-notifications | 34 of 95 | 36% |
| cognito-identity | 404 of 965 | 42% |
| cognito-idp | 1,790 of 3,982 | 45% |
| comprehend | 69 of 247 | 28% |
| comprehendmedical | 0 of 32 | 0% |
| compute-optimizer-automation | 4 of 13 | 31% |
| compute-optimizer | 26 of 70 | 37% |
| config | 281 of 774 | 36% |
| connect | 28 of 558 | 5% |
| connectcampaigns | 0 of 28 | 0% |
| connectcampaignsv2 | 0 of 43 | 0% |
| connectcases | 12 of 182 | 7% |
| connecthealth | 20 of 142 | 14% |
| connectparticipant | 2 of 26 | 8% |
| connectscheduling | 0 of 20 | 0% |
| context | 3 of 68 | 4% |
| continuum | 11 of 119 | 9% |
| controlcatalog | 0 of 1,408 | 0% |
| controltower | 2 of 20 | 10% |
| cost-optimization-hub | 16 of 37 | 43% |
| credentialbroker-control | 1 of 131 | 1% |
| credentialbroker | 5 of 14 | 36% |
| cur | 30 of 54 | 56% |
| customer-profiles | 263 of 623 | 42% |
| databrew | 111 of 202 | 55% |
| dataexchange | 5 of 95 | 5% |
| datasync | 78 of 220 | 35% |
| datazone | 119 of 818 | 15% |
| dax | 13 of 42 | 31% |
| deadline | 84 of 721 | 12% |
| detective | 15 of 48 | 31% |
| devicefarm | 7 of 81 | 9% |
| devops-agent | 0 of 209 | 0% |
| directconnect | 0 of 29 | 0% |
| dlm | 38 of 79 | 48% |
| dms | 106 of 445 | 24% |
| docdb-elastic | 0 of 16 | 0% |
| docdb | 68 of 156 | 44% |
| drs | 17 of 140 | 12% |
| ds-data | 0 of 26 | 0% |
| ds | 48 of 176 | 27% |
| dsql | 6 of 96 | 6% |
| dynamodb | 6,767 of 11,606 | 58% |
| dynamodbstreams | 39 of 110 | 35% |
| ebs | 2 of 95 | 2% |
| ec2-instance-connect | 21 of 28 | 75% |
| ec2 | 1,973 of 7,335 | 27% |
| ecr-public | 84 of 425 | 20% |
| ecr | 320 of 1,097 | 29% |
| ecs | 841 of 2,138 | 39% |
| efs | 75 of 208 | 36% |
| eks-auth | 0 of 9 | 0% |
| eks | 241 of 780 | 31% |
| elasticache | 199 of 580 | 34% |
| elasticbeanstalk | 181 of 527 | 34% |
| elb-proxy | 35 of 79 | 44% |
| elb | 110 of 201 | 55% |
| elbv2 | 797 of 1,618 | 49% |
| elementalinference | 1 of 101 | 1% |
| emr-containers | 12 of 39 | 31% |
| emr-serverless | 23 of 127 | 18% |
| emr | 498 of 856 | 58% |
| endusermessaging | 5 of 113 | 4% |
| entityresolution | 31 of 77 | 40% |
| es | 45 of 289 | 16% |
| eventbridgev2 | 23 of 212 | 11% |
| events | 927 of 1,750 | 53% |
| evs | 5 of 32 | 16% |
| firehose | 517 of 734 | 70% |
| fis | 87 of 285 | 31% |
| fms | 1 of 14 | 7% |
| freetier | 2 of 6 | 33% |
| fsx | 20 of 82 | 24% |
| gamelift | 236 of 617 | 38% |
| gameliftstreams | 13 of 98 | 13% |
| geo-maps | 0 of 12 | 0% |
| geo-places | 0 of 20 | 0% |
| geo-routes | 0 of 30 | 0% |
| globalaccelerator | 21 of 96 | 22% |
| glue | 1,356 of 3,129 | 43% |
| grafana | 5 of 19 | 26% |
| greengrassv2 | 12 of 82 | 15% |
| groundstation | 18 of 82 | 22% |
| guardduty | 28 of 562 | 5% |
| health | 0 of 5 | 0% |
| healthlake | 19 of 82 | 23% |
| iam | 976 of 3,019 | 32% |
| identitystore | 50 of 66 | 76% |
| imagebuilder | 124 of 530 | 23% |
| inspector-scan | 0 of 11 | 0% |
| inspector2 | 7 of 80 | 9% |
| interconnect | 5 of 22 | 23% |
| internetmonitor | 21 of 78 | 27% |
| invoicing | 12 of 46 | 26% |
| iot-data | 12 of 179 | 7% |
| iot-jobs-data | 57 of 164 | 35% |
| iot-managed-integrations | 7 of 126 | 6% |
| iot | 457 of 1,558 | 29% |
| iotdeviceadvisor | 12 of 37 | 32% |
| iotsecuretunneling | 4 of 56 | 7% |
| iotsitewise | 13 of 464 | 3% |
| iottwinmaker | 29 of 42 | 69% |
| iotwireless | 237 of 639 | 37% |
| ivs-realtime | 8 of 56 | 14% |
| ivs | 10 of 84 | 12% |
| ivschat | 0 of 57 | 0% |
| kafka | 76 of 342 | 22% |
| kafkaconnect | 6 of 35 | 17% |
| keyspaces | 21 of 47 | 45% |
| keyspacesstreams | 2 of 12 | 17% |
| kinesis-video-archived-media | 8 of 76 | 11% |
| kinesis-video-media | 0 of 1 | 0% |
| kinesis-video-signaling | 3 of 21 | 14% |
| kinesis | 434 of 1,061 | 41% |
| kinesisanalyticsv2 | 76 of 199 | 38% |
| kinesisvideo | 14 of 145 | 10% |
| kms | 395 of 1,321 | 30% |
| lakeformation | 113 of 264 | 43% |
| lambda-core | 36 of 123 | 29% |
| lambda-microvms | 57 of 232 | 25% |
| lambda-web | 19 of 62 | 31% |
| lambda | 1,339 of 3,501 | 38% |
| launch-wizard | 5 of 33 | 15% |
| lexv2-models | 91 of 607 | 15% |
| lexv2-runtime | 6 of 49 | 12% |
| license-manager-linux-subscriptions | 1 of 22 | 5% |
| license-manager-user-subscriptions | 17 of 37 | 46% |
| license-manager | 61 of 248 | 25% |
| lightsail | 140 of 561 | 25% |
| location | 129 of 333 | 39% |
| logs | 1,105 of 2,540 | 44% |
| macie2 | 1 of 29 | 3% |
| mailmanager | 19 of 56 | 34% |
| marketplace-agreement | 13 of 50 | 26% |
| marketplace-catalog | 11 of 38 | 29% |
| marketplace-deployment | 0 of 1 | 0% |
| marketplace-discovery | 2 of 32 | 6% |
| marketplace-entitlement | 1 of 2 | 50% |
| mediaconnect | 4 of 132 | 3% |
| mediaconvert | 30 of 111 | 27% |
| medialive | 45 of 396 | 11% |
| mediapackage-vod | 10 of 79 | 13% |
| mediapackage | 19 of 93 | 20% |
| mediapackagev2 | 63 of 140 | 45% |
| mediatailor | 7 of 26 | 27% |
| medical-imaging | 11 of 38 | 29% |
| memorydb | 55 of 250 | 22% |
| meteringmarketplace | 0 of 74 | 0% |
| mgn | 78 of 428 | 18% |
| mpa | 12 of 38 | 32% |
| mq | 16 of 82 | 20% |
| mwaa-serverless | 13 of 34 | 38% |
| mwaa | 0 of 25 | 0% |
| neptune-graph | 1 of 24 | 4% |
| neptune | 44 of 183 | 24% |
| neptunedata | 30 of 43 | 70% |
| network-firewall | 34 of 170 | 20% |
| network-security-manager | 10 of 83 | 12% |
| networkflowmonitor | 4 of 57 | 7% |
| networkmanager | 148 of 522 | 28% |
| networkmonitor | 4 of 23 | 17% |
| notifications | 1 of 12 | 8% |
| notificationscontacts | 0 of 37 | 0% |
| nova-act | 4 of 51 | 8% |
| oam | 4 of 22 | 18% |
| observabilityadmin | 18 of 83 | 22% |
| odb | 0 of 143 | 0% |
| omics | 150 of 517 | 29% |
| opensearch | 142 of 811 | 18% |
| opensearchmemory | 7 of 138 | 5% |
| opensearchserverless | 35 of 215 | 16% |
| osis | 2 of 30 | 7% |
| outposts | 34 of 126 | 27% |
| partnercentral-account | 7 of 88 | 8% |
| partnercentral-benefits | 0 of 17 | 0% |
| partnercentral-channel | 2 of 2 | 100% |
| partnercentral-marketing | 0 of 84 | 0% |
| partnercentral-revenue-measurement | 6 of 18 | 33% |
| partnercentral-selling | 0 of 76 | 0% |
| payment-cryptography-data | 43 of 81 | 53% |
| payment-cryptography | 12 of 73 | 16% |
| payments | 0 of 23 | 0% |
| pca-connector-ad | 1 of 42 | 2% |
| pca-connector-scep | 0 of 16 | 0% |
| pcs | 82 of 179 | 46% |
| personalize-events | 5 of 49 | 10% |
| personalize-runtime | 0 of 25 | 0% |
| personalize | 92 of 441 | 21% |
| pi | 2 of 26 | 8% |
| pinpoint-sms-voice-v2 | 31 of 176 | 18% |
| pinpoint-sms-voice | 2 of 5 | 40% |
| pinpoint | 29 of 137 | 21% |
| pipes | 484 of 767 | 63% |
| polly | 18 of 74 | 24% |
| pricing-plan-manager | 36 of 78 | 46% |
| pricing | 2 of 40 | 5% |
| qconnect | 20 of 239 | 8% |
| quicksight | 15 of 65 | 23% |
| ram | 17 of 161 | 11% |
| rbin | 0 of 40 | 0% |
| rds-data | 41 of 129 | 32% |
| rds | 381 of 1,545 | 25% |
| redshift-data | 44 of 207 | 21% |
| redshift-serverless | 57 of 114 | 50% |
| redshift | 156 of 622 | 25% |
| rekognition | 33 of 172 | 19% |
| resiliencehub | 11 of 99 | 11% |
| resiliencehubv2 | 28 of 159 | 18% |
| resource-explorer-2 | 9 of 16 | 56% |
| resource-groups | 17 of 106 | 16% |
| resourcegroupstaggingapi | 79 of 130 | 61% |
| rolesanywhere | 13 of 94 | 14% |
| route53-recovery-cluster | 3 of 22 | 14% |
| route53-recovery-control-config | 16 of 48 | 33% |
| route53 | 199 of 894 | 22% |
| route53domains | 6 of 66 | 9% |
| route53globalresolver | 2 of 35 | 6% |
| route53profiles | 32 of 59 | 54% |
| route53resolver | 249 of 594 | 42% |
| rtbfabric | 9 of 54 | 17% |
| rum | 73 of 283 | 26% |
| s3 | 6,277 of 13,527 | 46% |
| s3control | 126 of 546 | 23% |
| s3files | 50 of 79 | 63% |
| s3outposts | 5 of 15 | 33% |
| s3tables | 363 of 683 | 53% |
| s3vectors | 219 of 627 | 35% |
| sagemaker-featurestore-runtime | 2 of 17 | 12% |
| sagemaker-metrics | 2 of 26 | 8% |
| sagemaker-runtime | 19 of 74 | 26% |
| sagemaker | 913 of 2,132 | 43% |
| sagemakerjobruntime | 0 of 31 | 0% |
| sagemakertrainingsessionruntime | 5 of 34 | 15% |
| savingsplans | 1 of 27 | 4% |
| scheduler | 441 of 692 | 64% |
| schemas | 2 of 298 | 1% |
| secretsmanager | 339 of 1,054 | 32% |
| security-ir | 1 of 2 | 50% |
| securityagent | 50 of 250 | 20% |
| securityhub | 12 of 95 | 13% |
| securitylake | 1 of 21 | 5% |
| serverlessrepo | 0 of 71 | 0% |
| service-quotas | 4 of 277 | 1% |
| servicecatalog | 109 of 435 | 25% |
| servicediscovery | 124 of 212 | 58% |
| ses | 149 of 339 | 44% |
| sesv2 | 130 of 495 | 26% |
| shield | 1 of 37 | 3% |
| signer-data | 5 of 25 | 20% |
| signer | 5 of 54 | 9% |
| signin | 3 of 20 | 15% |
| simpledbv2 | 4 of 23 | 17% |
| sns | 228 of 480 | 48% |
| socialmessaging | 0 of 71 | 0% |
| sqs | 495 of 1,129 | 44% |
| ssm-guiconnect | 1 of 10 | 10% |
| ssm-quicksetup | 10 of 36 | 28% |
| ssm-sap | 5 of 36 | 14% |
| ssm | 882 of 2,874 | 31% |
| sso-admin | 36 of 83 | 43% |
| sso-oidc | 1 of 6 | 17% |
| sso | 0 of 24 | 0% |
| stepfunctions | 673 of 1,485 | 45% |
| storagegateway | 19 of 185 | 10% |
| sts | 72 of 300 | 24% |
| supplychain | 4 of 114 | 4% |
| support-app | 3 of 17 | 18% |
| sustainability | 6 of 29 | 21% |
| swf | 273 of 411 | 66% |
| synthetics | 7 of 33 | 21% |
| taxsettings | 3 of 15 | 20% |
| textract | 33 of 129 | 26% |
| timestream-influxdb | 2 of 12 | 17% |
| transcribe | 30 of 109 | 28% |
| transfer | 240 of 737 | 33% |
| translate | 5 of 45 | 11% |
| trustedadvisor | 0 of 7 | 0% |
| uxc | 18 of 35 | 51% |
| verifiedpermissions | 9 of 162 | 6% |
| vpc-lattice | 4 of 116 | 3% |
| wafv2 | 247 of 796 | 31% |
| wellarchitected | 45 of 336 | 13% |
| wickr | 0 of 46 | 0% |
| wisdom | 4 of 137 | 3% |
| workspaces-instances | 13 of 31 | 42% |
| workspaces | 19 of 83 | 23% |
| xray | 74 of 430 | 17% |
<!-- /results -->

## How to read it

- **It is stricter than most apps.** A step fails for a missing optional field, and
  a step that needs an earlier failed step fails with it.
- **The suite covers some features better than others.** Do not rank services by
  their share. A service that DevCloud serves only through the
  [CRUD engine](crud-engine.md) can still match some steps, mostly refusals.
- **It does not test everything.** The recorded tests seldom check asynchronous
  results, such as whether an event reaches its target.
- **Compare numbers only for the same suite version.** CI pins the suite.

## In CI

Each test runs on a fresh server. The job fails if a service matches fewer steps than
in [baseline.json](../test/evaluation/baseline.json). The share does not have to rise.
A test below the baseline runs up to three times, and the best run counts.

To run it, or to record a better result with `--update`:

```bash
git clone https://github.com/aws/aws-emulator-evaluation-suite /tmp/suite
git -C /tmp/suite checkout f50b34c641b6bf6672ece25e44e6ac269475d276
CGO_ENABLED=0 go build -o dist/devcloud ./cmd/devcloud
uv run --project /tmp/suite python test/evaluation/run.py /tmp/suite dist/devcloud
```

The whole suite has 20,061 tests and takes a while. `--only sqs` runs one service.
CI stores its counts as artifacts named `evaluation-1` to `evaluation-4`; to record
those, pass the files with `--merge ... --update`.

A change that lowers a count on purpose must commit the new baseline and say why.
