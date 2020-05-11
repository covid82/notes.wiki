#### Create a new AWS t2.micro instance with image 'Amazon Linux 2 AMI (HVM), SSD Volume Type - ami-06ce3edf0cff21f07'
#### Attach EKS role to the create instance;
#### Login to the created instance;
#### Configure aws cli:
```
aws configure
```
#### Update repo:
```
sudo yum update -y
```
#### Install Git:
```
sudo yum install git -y
```
#### Verify Git installation:
```
git version
```
#### Install jx:
```
curl -L https://github.com/jenkins-x/jx/releases/download/v2.1.31/jx-linux-amd64.tar.gz | tar xzv 
sudo mv jx /usr/bin
```
#### Check that jx command is installed by running:
```
jx --version
```
The command should return version **2.1.31**;
#### Create EKS cluster:
```
sudo jx create cluster eks --skip-installation
```




#### Create a cluster:
```
jx create cluster eks --cluster-name    eks-cluster \
                      --domain          covid82.org \
                      --zones eu-west-1a,eu-west-1b \
                      --docker-registry 489683348645.dkr.ecr.eu-west-1.amazonaws.com \
                      --nodes           2 \
                      --nodes-min       2 \
                      --nodes-max       2 \
                      --node-type       t2.medium
```
#### Create a simple spring boot application:
```
jx create project
```