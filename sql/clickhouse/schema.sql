
-- ============================================================
-- ShopFlow: ClickHouse Gold Warehouse Schema
-- ============================================================

-- DIMENSION TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS shopflow.dim_customer
(
    run_id UInt64,
    customer_key Nullable(String),
    customer_id Nullable(String),
    customer_unique_id Nullable(String),
    customer_zip_code_prefix Nullable(Int32),
    customer_city Nullable(String),
    customer_state Nullable(String),
    hashdiff Nullable(String),
    valid_from Nullable(DateTime64(6)),
    valid_to Nullable(DateTime64(6)),
    is_current Nullable(Bool)
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(customer_key, ''));


CREATE TABLE IF NOT EXISTS shopflow.dim_date
(
    run_id UInt64,
    date_key Nullable(Int32),
    date Nullable(Date),
    year Nullable(Int32),
    quarter Nullable(Int32),
    month Nullable(Int32),
    month_name Nullable(String),
    day Nullable(Int32),
    day_of_year Nullable(Int32),
    day_of_week Nullable(Int32),
    day_name Nullable(String),
    week_of_year Nullable(Int32)
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(date_key, 0));


CREATE TABLE IF NOT EXISTS shopflow.dim_order
(
    run_id UInt64,
    order_key Nullable(String),
    order_id Nullable(String),
    customer_id Nullable(String),
    order_status Nullable(String),
    order_purchase_timestamp Nullable(DateTime64(6)),
    order_approved_at Nullable(DateTime64(6)),
    order_delivered_carrier_date Nullable(DateTime64(6)),
    order_delivered_customer_date Nullable(DateTime64(6)),
    order_estimated_delivery_date Nullable(DateTime64(6))
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(order_key, ''));


CREATE TABLE IF NOT EXISTS shopflow.dim_payment_type
(
    run_id UInt64,
    payment_type_key Nullable(String),
    payment_type Nullable(String)
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(payment_type_key, ''));


CREATE TABLE IF NOT EXISTS shopflow.dim_product
(
    run_id UInt64,
    product_key Nullable(String),
    product_id Nullable(String),
    product_category_name Nullable(String),
    product_name_lenght Nullable(Float32),
    product_description_lenght Nullable(Float32),
    product_photos_qty Nullable(Float32),
    product_weight_g Nullable(Float32),
    product_length_cm Nullable(Float32),
    product_height_cm Nullable(Float32),
    product_width_cm Nullable(Float32)
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(product_key, ''));


CREATE TABLE IF NOT EXISTS shopflow.dim_review
(
    run_id UInt64,
    review_key Nullable(String),
    review_id Nullable(String),
    order_id Nullable(String),
    review_comment_title Nullable(String),
    review_comment_message Nullable(String),
    review_creation_date Nullable(DateTime64(6)),
    review_answer_timestamp Nullable(DateTime64(6))
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(review_key, ''));


CREATE TABLE IF NOT EXISTS shopflow.dim_seller
(
    run_id UInt64,
    seller_key Nullable(String),
    seller_id Nullable(String),
    seller_zip_code_prefix Nullable(Int32),
    seller_city Nullable(String),
    seller_state Nullable(String)
)
ENGINE = MergeTree
ORDER BY (run_id, ifNull(seller_key, ''));


-- FACT TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS shopflow.fact_payments
(
    run_id UInt64,
    order_key Nullable(String),
    payment_type_key Nullable(String),
    payment_date_key Nullable(Int32),
    order_id Nullable(String),
    payment_sequential Nullable(Int32),
    payment_installments Nullable(Int32),
    payment_value Nullable(Decimal(12, 2))
)
ENGINE = MergeTree
ORDER BY
(
    run_id,
    ifNull(order_id, ''),
    ifNull(payment_sequential, 0)
);


CREATE TABLE IF NOT EXISTS shopflow.fact_reviews
(
    run_id UInt64,
    order_key Nullable(String),
    review_key Nullable(String),
    review_date_key Nullable(Int32),
    review_id Nullable(String),
    order_id Nullable(String),
    review_score Nullable(Int32)
)
ENGINE = MergeTree
ORDER BY
(
    run_id,
    ifNull(order_id, ''),
    ifNull(review_id, '')
);


CREATE TABLE IF NOT EXISTS shopflow.fact_sales
(
    run_id UInt64,
    order_key Nullable(String),
    customer_key Nullable(String),
    product_key Nullable(String),
    seller_key Nullable(String),
    order_date_key Nullable(Int32),
    order_id Nullable(String),
    order_item_id Nullable(Int32),
    order_purchase_timestamp Nullable(DateTime64(6)),
    shipping_limit_date Nullable(DateTime64(6)),
    price Nullable(Decimal(12, 2)),
    freight_value Nullable(Decimal(12, 2)),
    line_total_amount Nullable(Decimal(13, 2))
)
ENGINE = MergeTree
ORDER BY
(
    run_id,
    ifNull(order_id, ''),
    ifNull(order_item_id, 0)
);
