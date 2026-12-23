// Every branch: build and archive.
// main: also run the app against the production databases, weekly or on demand via RUN_NOW.
// develop: also run the app against the development databases, on every build.
//
// Jenkins "Secret text" credentials required for the Run stage:
//   stock-integrity-app-db          ConnectionStrings:AppConnection (main)
//   stock-integrity-logging-db      ConnectionStrings:LoggingConnection (main)
//   stock-integrity-dev-app-db      ConnectionStrings:AppConnection (develop)
//   stock-integrity-dev-logging-db  ConnectionStrings:LoggingConnection (develop)
//   stock-integrity-api-key         API_KEY (both)
//   stock-integrity-api-secret      API_SECRET (both)
pipeline {
    // Must match the label on the dotnet agent, which needs the .NET 10 SDK.
    agent { label 'dotnet' }

    options {
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20', artifactNumToKeepStr: '5'))
    }

    triggers {
        // Saturdays, between 06:00 and 06:59 Jenkins time.
        cron(env.BRANCH_NAME == 'main' ? 'H 6 * * 6' : '')
    }

    parameters {
        booleanParam(name: 'RUN_NOW', defaultValue: false,
            description: 'Run the integrity check after building (main only, develop always runs)')
    }

    environment {
        DOTNET_NOLOGO = 'true'
        DOTNET_CLI_TELEMETRY_OPTOUT = 'true'
    }

    stages {
        stage('Build') {
            steps {
                sh '''
                    dotnet --list-sdks
                    rm -rf publish
                    dotnet publish StockIntegrity/StockIntegrity.csproj -c Release -o publish
                '''
                archiveArtifacts artifacts: 'publish/**', fingerprint: true
            }
        }

        stage('Run') {
            when {
                anyOf {
                    branch 'develop'
                    allOf {
                        branch 'main'
                        anyOf {
                            triggeredBy 'TimerTrigger'
                            expression { params.RUN_NOW == true }
                        }
                    }
                }
            }
            options {
                timeout(time: 2, unit: 'HOURS')
            }
            environment {
                APP_NAME = 'StockDataIntegrityLoader'
                // Only main gets the production databases.
                DB_CREDENTIAL_PREFIX = "${env.BRANCH_NAME == 'main' ? 'stock-integrity' : 'stock-integrity-dev'}"
            }
            steps {
                // The app reads these as environment variables. "__" means nesting,
                // so ConnectionStrings__AppConnection is ConnectionStrings:AppConnection.
                withCredentials([
                    string(credentialsId: "${env.DB_CREDENTIAL_PREFIX}-app-db", variable: 'ConnectionStrings__AppConnection'),
                    string(credentialsId: "${env.DB_CREDENTIAL_PREFIX}-logging-db", variable: 'ConnectionStrings__LoggingConnection'),
                    string(credentialsId: 'stock-integrity-api-key', variable: 'API_KEY'),
                    string(credentialsId: 'stock-integrity-api-secret', variable: 'API_SECRET')
                ]) {
                    sh 'dotnet publish/StockIntegrity.dll'
                }
            }
        }
    }

    post {
        always {
            deleteDir()
        }
    }
}
