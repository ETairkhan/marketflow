#!/bin/bash

# Load and tag images (using full paths)
echo "Loading Docker images..."
docker load -i ./exchange/exchange1_arm64.tar
docker load -i ./exchange/exchange2_arm64.tar
docker load -i ./exchange/exchange3_arm64.tar

echo "Images loaded and tagged."