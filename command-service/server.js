const express = require('express');
const { Pool } = require('pg');
const amqp = require('amqplib');
const { v4: uuidv4 } = require('uuid');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 8080;
const DATABASE_URL = process.env.DATABASE_URL;
const BROKER_URL = process.env.BROKER_URL;

// PostgreSQL connection
const pool = new Pool({
    connectionString: DATABASE_URL,
});

pool.on('error', (err) => {
    console.error('Unexpected error on idle client', err);
    process.exit(-1);
});

// RabbitMQ Connection
let channel = null;
let connection = null;

async function connectRabbitMQ() {
    try {
        connection = await amqp.connect(BROKER_URL);
        channel = await connection.createChannel();
        await channel.assertExchange('ecommerce_events', 'topic', { durable: true });
        console.log('Connected to RabbitMQ');
    } catch (error) {
        console.error('Failed to connect to RabbitMQ, retrying in 5s...', error);
        setTimeout(connectRabbitMQ, 5000);
    }
}

connectRabbitMQ();

// Wait for DB to be ready before accepting requests
async function waitForDB() {
    while (true) {
        try {
            const client = await pool.connect();
            client.release();
            console.log('Connected to PostgreSQL');
            break;
        } catch (err) {
            console.error('Waiting for PostgreSQL...', err.message);
            await new Promise(resolve => setTimeout(resolve, 2000));
        }
    }
}

// Outbox Poller
async function pollOutbox() {
    if (!channel) {
        setTimeout(pollOutbox, 2000);
        return;
    }

    const client = await pool.connect();
    try {
        await client.query('BEGIN');

        // Select unpublished events (lock them for update to prevent concurrent processing)
        const { rows } = await client.query(`
      SELECT * FROM outbox 
      WHERE published_at IS NULL 
      ORDER BY created_at ASC 
      FOR UPDATE SKIP LOCKED LIMIT 10
    `);

        for (const row of rows) {
            const { id, topic, payload } = row;
            try {
                const bufferedPayload = Buffer.from(typeof payload === 'string' ? payload : JSON.stringify(payload));
                // Publish to RabbitMQ
                const published = channel.publish('ecommerce_events', topic, bufferedPayload, { persistent: true });

                if (published) {
                    // Mark as published
                    await client.query('UPDATE outbox SET published_at = NOW() WHERE id = $1', [id]);
                    console.log(`Published event ${id} to topic ${topic}`);
                }
            } catch (pubErr) {
                console.error(`Failed to publish event ${id}`, pubErr);
            }
        }

        await client.query('COMMIT');
    } catch (err) {
        await client.query('ROLLBACK');
        console.error('Error polling outbox', err);
    } finally {
        client.release();
        setTimeout(pollOutbox, 1000); // Poll every second
    }
}

setTimeout(pollOutbox, 5000);

// Product Creation Endpoint
app.post('/api/products', async (req, res) => {
    const { name, category, price, stock } = req.body;
    if (!name || !category || price == null || stock == null) {
        return res.status(400).json({ error: 'Missing required fields' });
    }

    try {
        const { rows } = await pool.query(
            'INSERT INTO products (name, category, price, stock) VALUES ($1, $2, $3, $4) RETURNING id',
            [name, category, price, stock]
        );
        res.status(201).json({ productId: rows[0].id.toString() });
    } catch (error) {
        console.error('Error creating product:', error);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Order Creation Endpoint
app.post('/api/orders', async (req, res) => {
    const { customerId, items } = req.body;
    if (!customerId || !items || !items.length) {
        return res.status(400).json({ error: 'Invalid request body' });
    }

    const client = await pool.connect();
    try {
        await client.query('BEGIN');

        // Calculate total and prepare event items
        let total = 0;
        const eventItems = [];
        for (const item of items) {
            const { productId, quantity, price } = item;
            total += quantity * price;

            const productRes = await client.query('SELECT category FROM products WHERE id = $1', [productId]);
            const category = productRes.rows.length > 0 ? productRes.rows[0].category : 'Unknown';

            eventItems.push({ productId, quantity, price, category });
            // Depending on requirements, stock deduction could happen here
        }

        // Insert Order
        const orderRes = await client.query(
            'INSERT INTO orders (customer_id, total, status) VALUES ($1, $2, $3) RETURNING id, created_at',
            [customerId, total, 'PENDING']
        );
        const orderId = orderRes.rows[0].id;
        const createdAt = orderRes.rows[0].created_at;

        // Insert Order Items
        for (const item of items) {
            await client.query(
                'INSERT INTO order_items (order_id, product_id, quantity, price) VALUES ($1, $2, $3, $4)',
                [orderId, item.productId, item.quantity, item.price]
            );
        }

        // Insert Event into Outbox
        const eventId = uuidv4();
        const eventPayload = {
            eventType: 'OrderCreated',
            orderId: orderId.toString(),
            customerId: customerId.toString(),
            items: eventItems,
            total: total.toString(),
            timestamp: new Date().toISOString()
        };

        await client.query(
            'INSERT INTO outbox (id, topic, payload) VALUES ($1, $2, $3)',
            [eventId, 'order-events', JSON.stringify(eventPayload)]
        );

        await client.query('COMMIT');
        res.status(201).json({ orderId: orderId.toString() });
    } catch (error) {
        await client.query('ROLLBACK');
        console.error('Error creating order:', error);
        res.status(500).json({ error: 'Internal server error' });
    } finally {
        client.release();
    }
});

// Health check endpoint
app.get('/health', (req, res) => {
    res.status(200).send('OK');
});

waitForDB().then(() => {
    app.listen(PORT, () => {
        console.log(`Command Service running on port ${PORT}`);
    });
});
