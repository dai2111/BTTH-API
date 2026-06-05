const express = require('express');
const { Kafka } = require('kafkajs');
const winston = require('winston');
const cors = require('cors');
const crypto = require('crypto');
require('dotenv').config();

const app = express();

// Capture raw body buffer for signature verification
app.use(express.json({
    verify: (req, res, buf) => {
        req.rawBody = buf;
    }
}));
app.use(cors());

const PORT = process.env.PORT || 3001;

// 1. Cấu hình log Winston
const logger = winston.createLogger({
    level: 'info',
    format: winston.format.combine(
        winston.format.timestamp({ format: 'YYYY-MM-DD HH:mm:ss' }),
        winston.format.json()
    ),
    transports: [
        new winston.transports.Console(),
        new winston.transports.File({ filename: 'webhook-service.log' })
    ]
});

// 2. Cấu hình Kafka Producer
const kafka = new Kafka({
    clientId: 'webhook-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const producer = kafka.producer();

async function startKafka() {
    try {
        console.log('🔄 Đang kết nối tới Kafka Broker (Producer)...');
        await producer.connect();
        console.log('✅ Kết nối Kafka Producer thành công!');
    } catch (err) {
        console.error('❌ Lỗi kết nối Kafka Broker: ', err.message);
    }
}
startKafka();

app.use((req, res, next) => {
    logger.info(`Webhook Request: ${req.method} ${req.url}`);
    next();
});

// ==========================================
// CÁC ENDPOINT API THEO YÊU CẦU BÀI 2
// ==========================================

/**
 * 1. GET /webhook: Xác thực Webhook với Facebook
 */
app.get('/webhook', (req, res) => {
    const mode = req.query['hub.mode'];
    const token = req.query['hub.verify_token'];
    const challenge = req.query['hub.challenge'];

    const VERIFY_TOKEN = process.env.FB_VERIFY_TOKEN || 'my_verify_token_123';

    if (mode && token) {
        if (mode === 'subscribe' && token === VERIFY_TOKEN) {
            logger.info('Xác thực Webhook thành công với Facebook.');
            return res.status(200).send(challenge);
        } else {
            logger.warn('Xác thực Webhook thất bại: Token không chính xác.');
            return res.sendStatus(403);
        }
    }
    return res.status(400).send('Thiếu tham số xác thực.');
});

/**
 * 2. POST /webhook: Nhận sự kiện thời gian thực từ Facebook và đẩy vào Kafka
 */
app.post('/webhook', (req, res) => {
    const body = req.body;

    logger.info('Nhận sự kiện Webhook từ Facebook', { body });

    // A. Xác thực chữ ký nếu được kích hoạt
    if (process.env.VERIFY_SIGNATURE === 'true') {
        const signature = req.headers['x-hub-signature-256'];
        if (!signature) {
            logger.warn('Từ chối request: Thiếu header X-Hub-Signature-256.');
            return res.status(401).json({ error: 'Missing signature header' });
        }
        const parts = signature.split('=');
        if (parts[0] !== 'sha256') {
            return res.status(400).json({ error: 'Invalid signature algorithm' });
        }
        const expectedHash = parts[1];
        
        const hmac = crypto.createHmac('sha256', process.env.FB_APP_SECRET || 'my_facebook_app_secret_123');
        hmac.update(req.rawBody || '');
        const actualHash = hmac.digest('hex');

        if (actualHash !== expectedHash) {
            logger.warn('Từ chối request: Chữ ký không trùng khớp.');
            return res.status(401).json({ error: 'Signature mismatch' });
        }
    }

    // B. Phản hồi nhanh 200 OK ngay lập tức trước khi xử lý sâu
    res.status(200).send('EVENT_RECEIVED');

    // C. Xử lý chuẩn hóa và gửi Kafka bất đồng bộ ở background
    processWebhookEvent(body).catch(err => {
        logger.error('Lỗi xử lý webhook event bất đồng bộ:', { error: err.message });
    });
});

async function processWebhookEvent(body) {
    let commentsToProcess = [];

    if (body.object === 'page' && Array.isArray(body.entry)) {
        // Cấu trúc chuẩn của Facebook Webhooks
        for (const entry of body.entry) {
            if (Array.isArray(entry.changes)) {
                for (const change of entry.changes) {
                    if (change.field === 'feed' && change.value && change.value.item === 'comment' && change.value.verb === 'add') {
                        commentsToProcess.push({
                            comment_id: change.value.comment_id,
                            post_id: change.value.post_id || change.value.parent_id,
                            message: change.value.message,
                            sender_name: change.value.sender_name || 'Khách hàng ẩn danh',
                            sender_id: change.value.sender_id,
                            created_time: change.value.created_time
                        });
                    }
                }
            }
        }
    } else if (body.comment_id && body.message) {
        // Cấu trúc kiểm thử rút gọn
        commentsToProcess.push({
            comment_id: body.comment_id,
            post_id: body.post_id || 'mock_post_id',
            message: body.message,
            sender_name: body.sender_name || 'Khách hàng kiểm thử',
            sender_id: body.sender_id || 'mock_sender_id',
            created_time: body.created_time || Math.floor(Date.now() / 1000)
        });
    }

    if (commentsToProcess.length === 0) {
        return;
    }

    const KAFKA_TOPIC = process.env.KAFKA_TOPIC || 'raw_events';
    for (const comment of commentsToProcess) {
        logger.info(`Đang gửi bình luận đã chuẩn hóa vào Kafka Topic [${KAFKA_TOPIC}]`, { comment_id: comment.comment_id });
        await producer.send({
            topic: KAFKA_TOPIC,
            messages: [
                {
                    key: comment.comment_id,
                    value: JSON.stringify(comment)
                }
            ]
        });
        logger.info(`Gửi Kafka raw_events thành công: ${comment.comment_id}`);
    }
}

app.listen(PORT, () => {
    console.log(`🚀 Service [webhook-service] đang chạy ổn định tại port ${PORT}`);
});
