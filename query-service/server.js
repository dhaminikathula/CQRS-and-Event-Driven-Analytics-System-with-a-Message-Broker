const express = require('express');
const { Pool } = require('pg');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 8081;
const READ_DATABASE_URL = process.env.READ_DATABASE_URL;

const pool = new Pool({
    connectionString: READ_DATABASE_URL,
});

pool.on('error', (err) => {
    console.error('Unexpected error on idle client', err);
    process.exit(-1);
});

// Endpoint: Product Sales Analytics
app.get('/api/analytics/products/:productId/sales', async (req, res) => {
    const { productId } = req.params;
    try {
        const { rows } = await pool.query('SELECT * FROM product_sales_view WHERE product_id = $1', [productId]);

        if (rows.length === 0) {
            return res.status(200).json({
                productId: parseInt(productId),
                totalQuantitySold: 0,
                totalRevenue: 0,
                orderCount: 0
            });
        }

        const row = rows[0];
        res.status(200).json({
            productId: row.product_id,
            totalQuantitySold: parseInt(row.total_quantity_sold),
            totalRevenue: parseFloat(row.total_revenue),
            orderCount: parseInt(row.order_count)
        });
    } catch (error) {
        console.error('Error fetching product sales:', error);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Endpoint: Category Revenue Analytics
app.get('/api/analytics/categories/:category/revenue', async (req, res) => {
    const { category } = req.params;
    try {
        const { rows } = await pool.query('SELECT * FROM category_metrics_view WHERE category_name = $1', [category]);

        if (rows.length === 0) {
            return res.status(200).json({
                category,
                totalRevenue: 0,
                totalOrders: 0
            });
        }

        const row = rows[0];
        res.status(200).json({
            category: row.category_name,
            totalRevenue: parseFloat(row.total_revenue),
            totalOrders: parseInt(row.total_orders)
        });
    } catch (error) {
        console.error('Error fetching category revenue:', error);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Endpoint: Customer Lifetime Value (LTV)
app.get('/api/analytics/customers/:customerId/lifetime-value', async (req, res) => {
    const { customerId } = req.params;
    try {
        const { rows } = await pool.query('SELECT * FROM customer_ltv_view WHERE customer_id = $1', [customerId]);

        if (rows.length === 0) {
            return res.status(200).json({
                customerId: parseInt(customerId),
                totalSpent: 0,
                orderCount: 0,
                lastOrderDate: null
            });
        }

        const row = rows[0];
        res.status(200).json({
            customerId: row.customer_id,
            totalSpent: parseFloat(row.total_spent),
            orderCount: parseInt(row.order_count),
            lastOrderDate: row.last_order_date ? row.last_order_date.toISOString() : null
        });
    } catch (error) {
        console.error('Error fetching customer LTV:', error);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Endpoint: Sync Status (Lag reporting)
app.get('/api/analytics/sync-status', async (req, res) => {
    try {
        const { rows } = await pool.query('SELECT last_processed_event_timestamp FROM sync_status WHERE id = 1');

        let lastProcessedEventTimestamp = null;
        let lagSeconds = 0;

        if (rows.length > 0 && rows[0].last_processed_event_timestamp) {
            const timestampDate = new Date(rows[0].last_processed_event_timestamp);
            lastProcessedEventTimestamp = timestampDate.toISOString();
            const now = new Date();
            lagSeconds = Math.max(0, (now.getTime() - timestampDate.getTime()) / 1000);
        }

        res.status(200).json({
            lastProcessedEventTimestamp,
            lagSeconds
        });
    } catch (error) {
        console.error('Error fetching sync status:', error);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Health check endpoint
app.get('/health', (req, res) => {
    res.status(200).send('OK');
});

async function waitForDB() {
    while (true) {
        try {
            const client = await pool.connect();
            client.release();
            console.log('Connected to Read PostgreSQL');
            break;
        } catch (err) {
            console.error('Waiting for Read PostgreSQL...', err.message);
            await new Promise(resolve => setTimeout(resolve, 2000));
        }
    }
}

waitForDB().then(() => {
    app.listen(PORT, () => {
        console.log(`Query Service running on port ${PORT}`);
    });
});
