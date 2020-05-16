### Create AWS instance and install basic software
* Create a new EC2 instance:
  * **type**: t2.micro;
  * **image**: Amazon Linux 2 AMI (HVM), SSD Volume Type - ami-06ce3edf0cff21f07;

* Login to the created instance;

* Update yum repo:
  ```
  sudo yum update -y
  ```

* Create '~/bin' directory and add it to PATH:
  ```
  mkdir -p $HOME/bin && echo 'export PATH=$PATH:$HOME/bin' >> ~/.bashrc
  ```

* AWS CLI
  * Install:
    ```
    aws configure
    ```

* Java 11:
  * Install:
    ```
    sudo amazon-linux-extras install java-openjdk11 -y
    ```
  * Verify:
    ```
    java --version
    ```

* Kubectl
  * Download binary distribution:
    ```
    curl -o kubectl https://amazon-eks.s3.us-west-2.amazonaws.com/1.16.8/2020-04-16/bin/linux/amd64/kubectl
    ```
  * Make the file executable:
    ```
    chmod +x ./kubectl
    ```
  * Copy the file to '~/bin':
    ```
    cp ./kubectl $HOME/bin/kubectl
    ```
  * Verify:
    ```
    kubectl version --short --client
    ```

* AWS-IAM-Authenticator:
  * Copy binary distribution:
    ```
    curl -o aws-iam-authenticator https://amazon-eks.s3.us-west-2.amazonaws.com/1.16.8/2020-04-16/bin/linux/amd64/aws-iam-authenticator
    ```
  * Make the file executable:
    ```
    chmod +x ./aws-iam-authenticator
    ```
  * Copy the file to '~/bin':
    ```
    cp ./aws-iam-authenticator $HOME/bin/aws-iam-authenticator
    ```
  * Verify:
    ```
    aws-iam-authenticator version
    ```

* Eksctl
  * Copy binary disctibution:
    ```
    curl --silent --location "https://github.com/weaveworks/eksctl/releases/latest/download/eksctl_$(uname -s)_amd64.tar.gz" | tar xz -C /tmp
    ```

  * Move the file:
    ```
    mv /tmp/eksctl $HOME/bin/eksctl
    ```

  * Verify:
    ```
    eksctl version
    ```

* Helm
  * Install Helm:
    ```
    curl -L https://get.helm.sh/helm-v2.16.7-linux-386.tar.gz | tar xzv
    chmod +x linux-386/helm
    mv linux-386/helm $HOME/bin/helm
    ```

  * Verify installation:
    ```
    helm version --client
    ```

* Git
  * Install:
  ```
  sudo yum install git -y
  ```
  * Verify:
  ```
  git version
  ```

* Jx
  * Install jx:
    ```
    curl -L https://github.com/jenkins-x/jx/releases/download/v2.1.31/jx-linux-amd64.tar.gz | tar xzv 
    ```

  * Copy 
    ```
    sudo mv jx /usr/bin/jx
    ```

  * Verify installation:
    ```
    jx --version
    ```

### Create EKS cluster:
I couldn't make this command work smoothly. That is why it is necessary to invoke it twice.

The first command is called with sudo as it needs to install some libraries into '/usr/local/bin':
```
sudo jx create cluster eks --cluster-name    eks-cluster \
                           --domain          covid82.org \
                           --zones           eu-central-1a,eu-central-1b \
                           --docker-registry {aws_account}.dkr.ecr.{region}.amazonaws.com \
                           --nodes           2 \
                           --nodes-min       2 \
                           --nodes-max       2 \
                           --node-type       t2.medium
```
However, the command crashes with 'error: exit status 1' for some reason.

Running the same command without sude starts the cluster:
```
jx create cluster eks --cluster-name    eks-cluster \
                           --domain          covid82.org \
                           --zones           eu-central-1a,eu-central-1b \
                           --docker-registry {aws_account}.dkr.ecr.{region}.amazonaws.com \
                           --nodes           2 \
                           --nodes-min       2 \
                           --nodes-max       2 \
                           --node-type       t2.medium
```

It would be good what is the right way of creating an eks cluster with jx...

#### Fixing ECR issue:
* Verify that secret is configured incorrectly:
```
kubectl get secret jenkins-docker-cfg -o yaml
>>> ...{"config.json":"xxx SOME HASH xxx=="}...
```
* Decode the cache:
```
echo 'xxx SOME HASH xxx==' | base64 --decode
>>> {"credsStore": "ecr-login"}
```
* Delete incorrect secret:
```
kubectl delete secret jenkins-docker-cfg && echo '{ "credHelpers": { "{aws_account}.dkr.ecr.eu-west-1.amazonaws.com": "ecr-login" } }' >> config.json && kubectl create secret generic jenkins-docker-cfg  --from-file=./config.json && rm config.json
```

```
kubectl delete secret jenkins-docker-cfg
```

* Create correct secret:
```
echo '{ "credHelpers": { "{aws_account}.dkr.ecr.eu-west-1.amazonaws.com": "ecr-login" } }' >> config.json
kubectl create secret generic jenkins-docker-cfg  --from-file=./config.json
```

### Create a simple spring boot application:
```
jx create project
```

```
? Please enter the name you wish to use with git:  covid82
? Please enter the email address you wish to use with git:  [email]
? github.com username: covid82
```

### Delete EKS cluster
```
eksctl delete cluster --name eks-cluster
```