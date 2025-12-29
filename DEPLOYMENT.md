# VPS Deployment Guide

This guide explains how to deploy the Financial CDC Pipeline on a VPS (Virtual Private Server).

## Prerequisites

- VPS with Ubuntu 20.04+ or similar Linux distribution
- SSH access to the VPS
- Root or sudo access
- At least 4GB RAM and 20GB disk space recommended

## 1. Initial VPS Setup

### Update System Packages
```bash
sudo apt update && sudo apt upgrade -y
```

### Install Essential Tools
```bash
sudo apt install -y git curl wget build-essential
```

## 2. Python Environment Setup

### Option A: Using Conda (Recommended for Development)

#### Install Miniconda
```bash
cd /tmp
wget https://repo.anaconda.com/miniconda/Miniconda3-latest-Linux-x86_64.sh
bash Miniconda3-latest-Linux-x86_64.sh -b -p $HOME/miniconda3
echo 'export PATH="$HOME/miniconda3/bin:$PATH"' >> ~/.bashrc
source ~/.bashrc
```

#### Create and Activate Conda Environment
```bash
conda create -n de python=3.12 -y
conda activate de
```

#### Install Dependencies
```bash
# Navigate to project directory
cd /path/to/Financial-CDC-Pipeline

# Install all requirements
conda run -n de pip install -r generators/requirements.txt
conda run -n de pip install -r consumers/requirements.txt
conda run -n de pip install -r airflow/requirements.txt
```

### Option B: Using Python Virtual Environment (Recommended for Production)

#### Install Python 3.12
```bash
sudo apt install -y python3.12 python3.12-venv python3-pip
```

#### Create Virtual Environment
```bash
cd /path/to/Financial-CDC-Pipeline
python3.12 -m venv venv
source venv/bin/activate
```

#### Install Dependencies
```bash
pip install --upgrade pip
pip install -r generators/requirements.txt
pip install -r consumers/requirements.txt
pip install -r airflow/requirements.txt
```

## 3. Docker Setup

### Install Docker
```bash
# Install Docker
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh

# Add user to docker group (replace $USER with your username)
sudo usermod -aG docker $USER

# Log out and log back in for group changes to take effect
```

### Install Docker Compose
```bash
sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
sudo chmod +x /usr/local/bin/docker-compose
```

### Verify Installation
```bash
docker --version
docker-compose --version
```

## 4. Project Deployment

### Clone Repository
```bash
cd /opt  # or your preferred directory
git clone <your-repo-url> Financial-CDC-Pipeline
cd Financial-CDC-Pipeline
```

### Configure Environment
```bash
# Copy and edit environment file
cp config/.env.example config/.env
nano config/.env  # Edit with your VPS-specific settings
```

### Update Makefile for VPS (if using virtualenv instead of conda)

If you're using a Python virtual environment instead of conda, update the Makefile:

```makefile
# Replace conda run -n de with source venv/bin/activate && 
# Or use full path: /path/to/venv/bin/python
```

Or create a wrapper script:

```bash
#!/bin/bash
# wrapper.sh
source /path/to/Financial-CDC-Pipeline/venv/bin/activate
exec "$@"
```

## 5. Running Services

### Start Docker Services
```bash
cd docker
docker-compose up -d
```

### Register CDC Connector
```bash
# Wait for services to be ready (30-60 seconds)
sleep 30
make register-cdc
```

### Generate Initial Data
```bash
# Using conda
make generate-data

# Or using virtualenv
source venv/bin/activate
cd generators && python fake_data_generator.py --customers 1000 --merchants 5000 --accounts 2000 --transactions 10000
```

### Start Consumer (Background Process)
```bash
# Using systemd service (recommended for production)
# See section 6 for service configuration

# Or manually in screen/tmux
screen -S consumer
make start-consumer
# Press Ctrl+A then D to detach
```

### Start Generator (Background Process)
```bash
screen -S generator
make start-generator
# Press Ctrl+A then D to detach
```

## 6. Production Setup with Systemd Services

### Create Consumer Service
```bash
sudo nano /etc/systemd/system/finance-consumer.service
```

Add the following content (adjust paths and environment):

```ini
[Unit]
Description=Financial CDC Kafka Consumer
After=network.target docker.service

[Service]
Type=simple
User=your-username
WorkingDirectory=/opt/Financial-CDC-Pipeline
Environment="PATH=/opt/Financial-CDC-Pipeline/venv/bin:/usr/local/bin:/usr/bin:/bin"
ExecStart=/opt/Financial-CDC-Pipeline/venv/bin/python /opt/Financial-CDC-Pipeline/consumers/kafka_consumer.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

### Create Generator Service
```bash
sudo nano /etc/systemd/system/finance-generator.service
```

```ini
[Unit]
Description=Financial CDC Data Generator
After=network.target docker.service

[Service]
Type=simple
User=your-username
WorkingDirectory=/opt/Financial-CDC-Pipeline
Environment="PATH=/opt/Financial-CDC-Pipeline/venv/bin:/usr/local/bin:/usr/bin:/bin"
ExecStart=/opt/Financial-CDC-Pipeline/venv/bin/python /opt/Financial-CDC-Pipeline/generators/continuous_generator.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

### Enable and Start Services
```bash
sudo systemctl daemon-reload
sudo systemctl enable finance-consumer
sudo systemctl enable finance-generator
sudo systemctl start finance-consumer
sudo systemctl start finance-generator

# Check status
sudo systemctl status finance-consumer
sudo systemctl status finance-generator
```

## 7. Firewall Configuration

### Allow Required Ports
```bash
sudo ufw allow 22/tcp    # SSH
sudo ufw allow 5432/tcp  # PostgreSQL (if external access needed)
sudo ufw allow 9092/tcp  # Kafka (if external access needed)
sudo ufw allow 8082/tcp  # Airflow
sudo ufw allow 8088/tcp  # Superset
sudo ufw enable
```

## 8. Monitoring and Logs

### View Service Logs
```bash
# Docker services
cd docker && docker-compose logs -f

# Systemd services
sudo journalctl -u finance-consumer -f
sudo journalctl -u finance-generator -f
```

### Check Service Status
```bash
make status  # Docker services
sudo systemctl status finance-consumer
sudo systemctl status finance-generator
```

## 9. Using Python in VPS - Best Practices

### For Development (Conda)
```bash
# Activate conda environment
conda activate de

# Run Python scripts directly
python generators/fake_data_generator.py --customers 1000

# Or use conda run
conda run -n de python generators/fake_data_generator.py --customers 1000
```

### For Production (Virtual Environment)
```bash
# Activate virtual environment
source venv/bin/activate

# Run Python scripts
python generators/fake_data_generator.py --customers 1000

# Or use full path (no activation needed)
/path/to/venv/bin/python generators/fake_data_generator.py --customers 1000
```

### Using Full Paths in Scripts (No Activation Needed)
```bash
#!/bin/bash
# Use full path to Python interpreter
/path/to/Financial-CDC-Pipeline/venv/bin/python /path/to/Financial-CDC-Pipeline/generators/fake_data_generator.py
```

### Using Shebang in Python Scripts
Add to the top of your Python scripts:
```python
#!/usr/bin/env python3
# or
#!/path/to/venv/bin/python
```

Then make executable:
```bash
chmod +x generators/fake_data_generator.py
./generators/fake_data_generator.py --customers 1000
```

## 10. Troubleshooting

### Python Command Not Found
```bash
# Find Python location
which python3
which python

# Create symlink if needed
sudo ln -s /usr/bin/python3 /usr/bin/python
```

### Permission Denied Errors
```bash
# Fix permissions
sudo chown -R $USER:$USER /opt/Financial-CDC-Pipeline
chmod +x generators/*.py consumers/*.py
```

### Docker Permission Issues
```bash
# Add user to docker group
sudo usermod -aG docker $USER
# Log out and log back in
```

### Port Already in Use
```bash
# Find process using port
sudo lsof -i :8082
# Kill process
sudo kill -9 <PID>
```

## 11. Security Considerations

1. **Change Default Passwords**: Update all default credentials in `config/.env`
2. **Use SSH Keys**: Disable password authentication for SSH
3. **Firewall**: Only open necessary ports
4. **Regular Updates**: Keep system and dependencies updated
5. **Backup**: Set up regular backups of database and configurations
6. **SSL/TLS**: Use reverse proxy (nginx) with SSL certificates for web services

## 12. Backup and Recovery

### Database Backup
```bash
# PostgreSQL backup
docker exec finance-postgres pg_dump -U postgres finance > backup_$(date +%Y%m%d).sql

# Restore
docker exec -i finance-postgres psql -U postgres finance < backup_YYYYMMDD.sql
```

### Configuration Backup
```bash
tar -czf config_backup_$(date +%Y%m%d).tar.gz config/
```

## Quick Reference

```bash
# Start everything
make start
sleep 30
make register-cdc
make generate-data

# Start background services (using systemd)
sudo systemctl start finance-consumer finance-generator

# Check status
make status
sudo systemctl status finance-consumer finance-generator

# View logs
cd docker && docker-compose logs -f
sudo journalctl -u finance-consumer -f
```

