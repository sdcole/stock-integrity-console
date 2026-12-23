// Every branch: build and archive.
// main only: also run the app, weekly or on demand via RUN_NOW.
//
// Jenkins "Secret text" credentials required for the Run stage:
//   stock-integrity-app-db      ConnectionStrings:AppConnection
//   stock-integrity-logging-db  ConnectionStrings:LoggingConnection
//   stock-integrity-api-key     API_KEY
//   stock-integrity-api-secret  API_SECRET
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
            description: 'Run the integrity check after building (main only)')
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
                branch 'main'
                anyOf {
                    triggeredBy 'TimerTrigger'
                    expression { params.RUN_NOW == true }
                }
            }
            options {
                timeout(time: 2, unit: 'HOURS')
            }
            environment {
                APP_NAME = 'StockDataIntegrityLoader'
            }
            steps {
                // The app reads these as environment variables. "__" means nesting,
                // so ConnectionStrings__AppConnection is ConnectionStrings:AppConnection.
                withCredentials([
                    string(credentialsId: 'stock-integrity-app-db', variable: 'ConnectionStrings__AppConnection'),
                    string(credentialsId: 'stock-integrity-logging-db', variable: 'ConnectionStrings__LoggingConnection'),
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
