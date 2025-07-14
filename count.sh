# For each exchange file, count the number of JSON records
# Assuming the files are named exchange1.tar, exchange2.tar, exchange3.tar

# Extract and count records (this creates a temporary directory)
mkdir temp_count
tar -xf exchange/exchange1_amd64.tar -C temp_count
find temp_count -type f -name "*.json" -exec wc -l {} +


# Repeat for each exchange file