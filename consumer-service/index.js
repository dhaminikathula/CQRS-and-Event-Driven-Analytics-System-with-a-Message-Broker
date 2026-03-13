const { Pool } = require('pg');
const amqp = require('amqplib');

const BROKER_URL = process.env.BROKER_URL;
const READ_DATABASE_URL = process.env.READ_DATABASE_URL;

const pool = new Pool({
    connectionString: READ_DATABASE_URL,
});

pool.on('error', (err) => {
    console.error('Unexpected error on idle client', err);
    process.exit(-1);
});

async function connectRabbitMQ() {
    try {
        const connection = await amqp.connect(BROKER_URL);
        const channel = await connection.createChannel();

        await channel.assertExchange('ecommerce_events', 'topic', { durable: true });

        // Setup queues
        const { queue } = await channel.assertQueue('order_events_queue', { durable: true });
        await channel.bindQueue(queue, 'ecommerce_events', 'order-events');

        console.log('Connected to RabbitMQ, waiting for events...');

        channel.consume(queue, async (msg) => {
            if (msg !== null) {
                try {
                    await processEvent(JSON.parse(msg.content.toString()), msg.properties.messageId || 'no-id');
                    channel.ack(msg);
                } catch (error) {
                    console.error('Error processing message', error);
                    // If error is transient, we could nack with requeue=true. 
                    // For now, ack to prevent infinite loop or implement DLQ.
                    // In a real system, send to DLQ.
                    channel.nack(msg, false, false);
                }
            }
        });
    } catch (error) {
        console.error('Failed to connect to RabbitMQ, retrying in 5s...', error);
        setTimeout(connectRabbitMQ, 5000);
    }
}

async function processEvent(eventPayload, messageId) {
    // If no messageId, we can use the event payload ID if it has one. The event payload we send has `eventType`, etc.
    // Actually, wait, our command service didn't set msg.properties.messageId. We should check if eventPayload has an eventId. 
    // Let's use the payload's eventId or generate a hash. Wait, the `outbox` table row has an ID, but `payload` inside `outbox` just has `eventType`, `orderId`, etc. 
    // We need to use `orderId` as idempotency key for OrderCreated to be safe, or include `eventId` in payload from command-service.
    // Let's rely on eventPayload.eventId which we'll add to command-service.
    const eventId = eventPayload.eventId || eventPayload.orderId;

    const client = await pool.connect();
    try {
        await client.query('BEGIN');

        // Idempotency check
        const idCheck = await client.query('SELECT 1 FROM processed_events WHERE event_id = $1', [eventId]);
        if (idCheck.rows.length > 0) {
            console.log(`Event ${eventId} already processed. Skipping.`);
            await client.query('ROLLBACK');
            return;
        }

        // Mark as processed
        await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [eventId]);

        if (eventPayload.eventType === 'OrderCreated') {
            await processOrderCreated(client, eventPayload);
        }

        // Update sync_status
        if (eventPayload.timestamp) {
            await client.query(`UPDATE sync_status SET last_processed_event_timestamp = $1 WHERE id = 1`, [eventPayload.timestamp]);
        }

        await client.query('COMMIT');
        console.log(`Successfully processed event ${eventId}`);
    } catch (err) {
        await client.query('ROLLBACK');
        throw err;
    } finally {
        client.release();
    }
}

async function processOrderCreated(client, payload) {
    const { orderId, customerId, items, total, timestamp } = payload;

    // 1. Update customer_ltv_view
    await client.query(`
    INSERT INTO customer_ltv_view (customer_id, total_spent, order_count, last_order_date) 
    VALUES ($1, $2, 1, $3)
    ON CONFLICT (customer_id) 
    DO UPDATE SET 
      total_spent = customer_ltv_view.total_spent + EXCLUDED.total_spent,
      order_count = customer_ltv_view.order_count + 1,
      last_order_date = GREATEST(customer_ltv_view.last_order_date, EXCLUDED.last_order_date)
  `, [customerId, total, timestamp]);

    // 2. Update hourly_sales_view
    // Truncate timestamp to hour
    const dateStr = new Date(timestamp).toISOString();
    const hourStr = dateStr.substring(0, 13) + ':00:00Z'; // '2023-10-27T14:00:00Z'

    await client.query(`
    INSERT INTO hourly_sales_view (hour_timestamp, total_orders, total_revenue) 
    VALUES ($1, 1, $2)
    ON CONFLICT (hour_timestamp) 
    DO UPDATE SET 
      total_orders = hourly_sales_view.total_orders + 1,
      total_revenue = hourly_sales_view.total_revenue + EXCLUDED.total_revenue
  `, [hourStr, total]);

    // 3. Update product_sales_view and category_metrics_view
    for (const item of items) {
        const { productId, quantity, price, category } = item;
        const itemRevenue = quantity * price;

        await client.query(`
      INSERT INTO product_sales_view (product_id, total_quantity_sold, total_revenue, order_count) 
      VALUES ($1, $2, $3, 1)
      ON CONFLICT (product_id) 
      DO UPDATE SET 
        total_quantity_sold = product_sales_view.total_quantity_sold + EXCLUDED.total_quantity_sold,
        total_revenue = product_sales_view.total_revenue + EXCLUDED.total_revenue,
        order_count = product_sales_view.order_count + 1
    `, [productId, quantity, itemRevenue]);

        if (category) {
            await client.query(`
        INSERT INTO category_metrics_view (category_name, total_revenue, total_orders) 
        VALUES ($1, $2, 1)
        ON CONFLICT (category_name) 
        DO UPDATE SET 
          total_revenue = category_metrics_view.total_revenue + EXCLUDED.total_revenue,
          total_orders = category_metrics_view.total_orders + 1
      `, [category, itemRevenue]);
        }
    }
}

// Wait for DB to be ready before starting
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
    connectRabbitMQ();
});
