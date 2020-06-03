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
  sudo yum install -y postgresql-server postgresql-devel
  ```

* Verify the installation by connecting to the database:
  ```
  
  ```