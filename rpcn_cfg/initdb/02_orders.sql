USE mydb;

-- orders table (primary key required for snapshot mode)
CREATE TABLE IF NOT EXISTS orders (
    id          INT UNSIGNED    NOT NULL AUTO_INCREMENT,
    customer    VARCHAR(100)    NOT NULL,
    product     VARCHAR(100)    NOT NULL,
    quantity    INT UNSIGNED    NOT NULL DEFAULT 1,
    unit_price  DECIMAL(10, 2)  NOT NULL,
    status      ENUM('pending', 'processing', 'shipped', 'delivered', 'cancelled')
                                NOT NULL DEFAULT 'pending',
    created_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id)
);

-- Seed data
INSERT INTO orders (customer, product, quantity, unit_price, status) VALUES
    ('Alice Johnson',  'Laptop Pro 15',     1,  1299.99, 'delivered'),
    ('Bob Smith',      'Wireless Mouse',    2,    29.99, 'shipped'),
    ('Carol Williams', 'USB-C Hub',         1,    49.99, 'processing'),
    ('David Brown',    'Mechanical Keyboard',1,  149.99, 'pending'),
    ('Eva Martinez',   'Monitor 27"',       2,   399.99, 'delivered'),
    ('Frank Lee',      'Webcam HD',         1,    79.99, 'cancelled'),
    ('Grace Kim',      'Laptop Stand',      3,    35.00, 'shipped'),
    ('Henry Chen',     'SSD 1TB',           1,   109.99, 'processing'),
    ('Iris Patel',     'Noise Cancelling Headphones', 1, 249.99, 'pending'),
    ('James Wilson',   'Portable Charger',  2,    44.99, 'delivered');
