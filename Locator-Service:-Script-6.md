In this episonde we will persist IP registry into RDBMS!

# Script 6:

Let's start with installing Postgres into our cluster!

## Postgres

* Login to AWS and make sure K8S cluster is running;

* Add bitnami repo Helm:
  ```
  helm repo add bitnami https://charts.bitnami.com/bitnami
  helm repo update
  ```

* Create namespace `postgres`:
  ```
  kubectl create namespace persistence
  ```

* Install Postgres:
  ```
  helm install bitnami/postgresql --name persistence --namespace postgres-db
  ```

* Install `psql`:
  ```
  sudo amazon-linux-extras install postgresql10 vim epel
  ```

* Verify the installation by connecting to the database:
  ```
  export POSTGRES_PASSWORD=$(kubectl get secret --namespace postgres-db persistence-postgresql -o jsonpath="{.data.postgresql-password}" | base64 --decode)
  nohup kubectl port-forward --namespace postgres-db svc/persistence-postgresql 5432:5432 &
  PGPASSWORD="$POSTGRES_PASSWORD" psql --host 127.0.0.1 -U postgres -d postgres -p 5432
  ```

* The previous command should open a postres repl. While in repl let's create a new database `CREATE DATABASE registry OWNER postgres;`;

* Let's connect to the newly created database by typing `\c registry`;

* Now let's quit the postgres repl `\quit`;

## Registry Loader

Now let's switch to the workspace and implement an app that would load RIPE registry and persist it to our database!

* Go to https://github.com/new create a repo `registry-loader` and save repo URL as an env variable:
  ```
  export REGISTRY_LOADER_REPO_URL=<put your repo url here>
  ```

* Export workspace directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to the dir where you keep your projects:
  ```
  mkdir -p $WORKSPACE_DIR && cd $WORKSPACE_DIR
  ```

* Create a simple http4s project from an http4s.g8 template:
  ```
  sbt new http4s/http4s.g8 --name=registry-loader
  ```

* Switch dir and remove unused files:
  ```
  cd $WORKSPACE_DIR/registry-loader
  rm -rf src/main/scala/*
  rm -rf src/main/resources/META-INF
  rm -rf src/test/scala/*
  rm native-image-readme.md
  ```

* Create file `.gitignore`:
  ```
  .idea
  target
  ```

* Commit the code into gitub:
  ```
  git init
  git add .
  git commit -m "Initial commit"
  git remote add origin $REGISTRY_LOADER_REPO_URL
  git push origin master
  ```

* Open the project in Idea;

* Create a new git branch `REGISTRY-LOADER-1` from `master`;

* Create package `org.covid82.registry.loader`;
