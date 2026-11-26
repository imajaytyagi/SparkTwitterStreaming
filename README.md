# Spark Twitter Streaming
 
Create an application that plots out the popularity of tags associated with incoming tweets streamed live from Twitter.
 
Tweets are read from Twitter by a small Python script and pushed over a local socket to **Apache Spark Streaming**, which extracts the hashtags, keeps a running count of each one, and plots the most popular tags in a Jupyter notebook.
 
## Table of Contents
 
- [How It Works](#how-it-works)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Environment Setup](#environment-setup)
  - [1. Create the Virtual Machine](#1-create-the-virtual-machine)
  - [2. Install Ubuntu](#2-install-ubuntu)
  - [3. Install Python, Jupyter, Java, Scala and py4j](#3-install-python-jupyter-java-scala-and-py4j)
  - [4. Install and Configure Spark](#4-install-and-configure-spark)
- [Running the Application](#running-the-application)
- [Troubleshooting](#troubleshooting)
- [Additional Help](#additional-help)
## How It Works
 
```
Twitter  ──►  TweetRead.py  ──►  local TCP socket  ──►  Spark Streaming  ──►  hashtag counts  ──►  live plot
              (tweet source)                            (Spark Streaming.ipynb)                     (matplotlib / seaborn)
```
 
1. `TweetRead.py` connects to Twitter with your API credentials and streams incoming tweets to a local socket.
2. The notebook `Spark Streaming.ipynb` connects to that socket as a Spark Streaming source, extracts the hashtags from each tweet, and counts them.
3. The hashtag counts are converted to a pandas DataFrame and plotted as a bar chart that refreshes as new tweets arrive.
## Repository Structure
 
| File | Description |
| --- | --- |
| `TweetRead.py` | Streams live tweets from Twitter to a local socket. |
| `Spark Streaming.ipynb` | Spark Streaming job that counts hashtags and plots their popularity. |
| `README.md` | Project documentation and environment setup guide. |
 
## Prerequisites
 
- A machine (or virtual machine) running Ubuntu with at least **2 GB RAM** and **20 GB** free disk space
- Python 3 and Jupyter Notebook
- Java (JRE)
- Scala
- Apache Spark 2.4.6 (pre-built for Hadoop 2.7)
- Python libraries: `py4j`, `pandas`, `matplotlib`, `seaborn`, `tweepy`
- A Twitter developer account with API credentials (consumer key/secret and access token/secret)
> **Note:** Twitter (X) has restricted its streaming API access in recent years, so live streaming may require a paid API tier. Check the current access levels in the Twitter developer portal before you start. Also, try following this YouTube Tutorial on [How to get API Keys from X (Twitter) with Read and Write Access](https://www.youtube.com/watch?v=xwfp-580KOE)
 
## Environment Setup
 
If you already have Spark working on your machine, skip ahead to [Running the Application](#running-the-application). Otherwise, the steps below set everything up inside an Ubuntu virtual machine using Oracle VirtualBox.
 
### 1. Create the Virtual Machine
 
Install [Oracle VM VirtualBox](https://www.virtualbox.org/) and download the [Ubuntu Desktop ISO](https://ubuntu.com/download/desktop) (this guide used `ubuntu-16.04.1-desktop-amd64.iso`).
 
**Create the VM**
 
1. Open VirtualBox and click **New** (`Ctrl+N`).
2. Fill in the name and operating system:
   - **Name:** `myspark`
   - **Machine Folder:** leave the default
   - **Type:** `Linux`
   - **Version:** `Ubuntu (64-bit)`
3. Click **Next**.
4. **Memory size:** set to **2048 MB** (the recommended 1024 MB is too low for Spark). Click **Next**.
5. **Hard disk:** choose **Create a virtual hard disk now** and click **Create**.
6. **Hard disk file type:** choose **VDI (VirtualBox Disk Image)** and click **Next**.
7. **Storage on physical hard disk:** choose **Fixed size** and click **Next**.
8. **File location and size:** set the size to about **20 GB** and click **Create**. VirtualBox allocates the whole disk up front, which takes a few minutes.
**Adjust the VM settings**
 
1. Right-click the `myspark` VM and choose **Settings** (`Ctrl+S`).
2. Go to **System → Processor** and increase the processors from `1` to **3** (do not exceed what your host machine can spare).
3. Go to **Display → Screen** and set **Video Memory** to **64 MB**. Enabling **3D Acceleration** is optional.
4. Click **OK**.
### 2. Install Ubuntu
 
1. Select the `myspark` VM and click **Start**.
2. When asked to **Select start-up disk**, click the folder icon, pick the Ubuntu ISO, and click **Start**.
3. On the welcome screen, choose your language and click **Install Ubuntu**.
4. On **Installation type**, select **Erase disk and install Ubuntu** and click **Install Now**. This only erases the virtual disk you just created, not your real computer.
5. Follow the remaining prompts (time zone, keyboard layout, user name and password).
6. When you see **Installation Complete**, click **Restart Now**.
### 3. Install Python, Jupyter, Java, Scala and py4j
 
Open a terminal in the new Ubuntu VM and run the following.
 
**Python 3**
 
```bash
sudo apt install python3
sudo apt install python3-pip
```
 
**Jupyter** (use any one of these)
 
```bash
pip3 install jupyter
# OR
sudo apt install jupyter-core
# OR
sudo apt install jupyter-notebook
```
 
Start it with `jupyter notebook` (or `jupyter-notebook`).
 
**Java**
 
```bash
sudo apt-get update
sudo apt-get install default-jre
java -version        # verify the installation
```
 
> Spark 2.4.x requires **Java 8**. If `java -version` reports a newer version, install Java 8 with `sudo apt-get install openjdk-8-jre` and select it using `sudo update-alternatives --config java`.
 
**Scala**
 
```bash
sudo apt-get install scala
scala -version       # verify the installation
```
 
**py4j** (the library that connects Java and Scala with Python)
 
```bash
pip3 install py4j
```
 
**Python libraries used by this project**
 
```bash
pip3 install pandas matplotlib seaborn tweepy
```
 
### 4. Install and Configure Spark
 
1. Download Spark from the [Apache Spark website](https://spark.apache.org/downloads.html). This project was built with **spark-2.4.6-bin-hadoop2.7**, which is available from the [Apache archive](https://archive.apache.org/dist/spark/spark-2.4.6/).
2. Open a terminal in the directory where the downloaded archive is, and extract it:
```bash
sudo tar -zxvf spark-2.4.6-bin-hadoop2.7.tgz
```
 
3. Tell Python where to find Spark by adding the following lines to the end of `~/.bashrc` (change the folder name to match your Spark version and location):
```bash
export SPARK_HOME='spark-2.4.6-bin-hadoop2.7'      # use the full path to the extracted folder
export PATH=$SPARK_HOME/bin:$PATH
export PYTHONPATH=$SPARK_HOME/python:$PYTHONPATH
export PYSPARK_DRIVER_PYTHON="jupyter"
export PYSPARK_DRIVER_PYTHON_OPTS="notebook"
export PYSPARK_PYTHON=python3
```
 
4. Reload the configuration:
```bash
source ~/.bashrc
```
 
With `PYSPARK_DRIVER_PYTHON` set to `jupyter`, running `pyspark` starts a Jupyter notebook with Spark already available.
 
## Running the Application
 
1. **Clone the repository**
```bash
git clone https://github.com/imajaytyagi/SparkTwitterStreaming.git
cd SparkTwitterStreaming
```
 
2. **Add your Twitter credentials** to `TweetRead.py` (consumer key, consumer secret, access token and access token secret). Do not commit real credentials to GitHub.
3. **Start the tweet stream** in one terminal:
```bash
python3 TweetRead.py
```
 
   Leave it running. It waits for Spark to connect, then starts sending tweets.
 
4. **Start the Spark Streaming notebook** in a second terminal:
```bash
pyspark
```
 
   Open `Spark Streaming.ipynb` and run all the cells. The hashtag popularity plot updates as new tweets arrive.
 
5. **Stop the application** by interrupting the notebook kernel and pressing `Ctrl+C` in the terminal running `TweetRead.py`.
## Troubleshooting
 
| Problem | Fix |
| --- | --- |
| `pyspark: command not found` | Check that `SPARK_HOME` points to the extracted Spark folder and that you ran `source ~/.bashrc`. |
| `ModuleNotFoundError: No module named 'py4j'` | Run `pip3 install py4j`, and make sure `PYTHONPATH` includes `$SPARK_HOME/python`. |
| Spark fails with a Java error | Spark 2.4.x needs Java 8. Check `java -version`. |
| Notebook can't connect to the socket | Start `TweetRead.py` first, and check that the host and port match in both files. |
| VM is slow or the installer hangs | Give the VM more RAM or CPUs under **Settings → System**. |
| No tweets arrive | Check your API credentials and that your Twitter developer account has streaming access. |
 
## Additional Help
 
- Step-by-step screenshots for setting up the Spark environment in a virtual machine: [Google Drive folder](https://drive.google.com/drive/folders/1FCJ2D0BFKiaOl9WL-Bcua3SSw6IYPhF1?usp=sharing)
- Setting up Spark on Windows: [YouTube tutorial](https://www.youtube.com/watch?v=dzIgEkgMirQ&t=19s) [Google Drive folder](https://drive.google.com/drive/folders/11BYXG8kFImQjvwpTOCbvcqTZHmR8QPxo?usp=sharing)
