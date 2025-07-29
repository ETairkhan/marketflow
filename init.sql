CREATE TABLE market_data (
                             pair_name VARCHAR(50) NOT NULL,
                             exchange VARCHAR(50) NOT NULL,
                             timestamp TIMESTAMP NOT NULL,
                             average_price DOUBLE PRECISION NOT NULL,
                             min_price DOUBLE PRECISION NOT NULL,
                             max_price DOUBLE PRECISION NOT NULL
);