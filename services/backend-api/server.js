const express = require('express');
const axios = require('axios');
const { Pool } = require('pg');
const winston = require('winston');
const cors = require('cors');
const { Kafka } = require('kafkajs');
const { initDB } = require('./init-db');
require('dotenv').config();

const app = reportAppErrors(express());
app.use(express.json());
app.use(cors());

function reportAppErrors(expressApp) {
    return expressApp;
}

const PORT = process.env.PORT || 3000;

// 1. Cấu hình ghi Log Winston
const logger = winston.createLogger({
    level: 'info',
    format: winston.format.combine(
        winston.format.timestamp({ format: 'YYYY-MM-DD HH:mm:ss' }),
        winston.format.json()
    ),
    transports: [
        new winston.transports.Console(),
        new winston.transports.File({ filename: 'facebook-api-requests.log' })
    ]
});

// 2. Kết nối Database
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
});

// Khởi tạo DB tự động
initDB(pool)
    .then(() => {
        logger.info('Database initialized successfully.');
    })
    .catch((err) => {
        logger.error('Failed to initialize database:', err);
    });

// 3. Cấu hình Kafka Client, Consumer và Producer
const kafka = new Kafka({
    clientId: process.env.KAFKA_CLIENT_ID || 'backend-api',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'backend-api-group' });
const producer = kafka.producer();

// Khởi chạy kết nối Kafka
async function startKafka() {
    try {
        console.log('🔄 backend-api đang kết nối tới Kafka Broker...');
        await consumer.connect();
        await producer.connect();
        console.log('✅ backend-api kết nối Kafka Consumer & Producer thành công!');

        // Lắng nghe hai topic: reply_commands và send_retry
        const REPLY_TOPIC = process.env.REPLY_TOPIC || 'reply_commands';
        const RETRY_TOPIC = process.env.RETRY_TOPIC || 'send_retry';
        const FAILED_TOPIC = process.env.FAILED_TOPIC || 'send_failed';

        await consumer.subscribe({ topic: REPLY_TOPIC, fromBeginning: false });
        await consumer.subscribe({ topic: RETRY_TOPIC, fromBeginning: false });
        console.log(`📡 backend-api đang nghe các lệnh từ [${REPLY_TOPIC}] và [${RETRY_TOPIC}]...`);

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const rawValue = message.value.toString();
                logger.info(`backend-api nhận message từ Kafka [Topic: ${topic}]`, { value: rawValue });

                try {
                    const payload = JSON.parse(rawValue);
                    const { command_id, comment_id, message: replyMessage } = payload;

                    if (!command_id || !comment_id || !replyMessage) {
                        logger.warn('Lệnh không đúng format, bỏ qua:', { payload });
                        return;
                    }

                    console.log(`⚡ [Kafka Consumer] Nhận lệnh phản hồi: Command ID [${command_id}], Comment [${comment_id}]`);

                    // A. Kiểm tra Idempotency Key trong DB
                    const checkKey = await pool.query('SELECT status FROM idempotency_keys WHERE command_id = $1', [command_id]);
                    if (checkKey.rowCount > 0) {
                        logger.warn(`Idempotency trigger: Command ${command_id} đã được xử lý trước đó. Bỏ qua.`);
                        console.log(`⚠️  Bỏ qua lệnh trùng lặp: Command ID [${command_id}]`);
                        return;
                    }

                    // B. Gọi Facebook Graph API hoặc giả lập
                    try {
                        const fbReplyId = await executeFacebookReply(comment_id, replyMessage);
                        
                        // C. Lưu key nếu thành công
                        await pool.query("INSERT INTO idempotency_keys (command_id, status) VALUES ($1, 'processed')", [command_id]);
                        logger.info(`Facebook Reply Success (Kafka): ID ${fbReplyId}`);
                        console.log(`✅ Trả lời bình luận thành công qua Facebook: Reply ID [${fbReplyId}]`);
                    } catch (fbError) {
                        logger.error(`Facebook API Call Failed (Kafka):`, { error: fbError.message });
                        console.error(`❌ Lỗi gọi Facebook API, chuyển vào [${FAILED_TOPIC}]...`);

                        // Publish sang topic send_failed
                        const failurePayload = {
                            command_id,
                            comment_id,
                            message: replyMessage,
                            error: fbError.message,
                            failed_at: new Date().toISOString()
                        };

                        await producer.send({
                            topic: FAILED_TOPIC,
                            messages: [
                                {
                                    key: command_id,
                                    value: JSON.stringify(failurePayload)
                                }
                            ]
                        });
                        console.log(`✅ Đã đẩy lệnh lỗi vào Kafka topic [${FAILED_TOPIC}].`);
                    }

                } catch (err) {
                    logger.error('Lỗi khi xử lý message từ Kafka tại backend-api:', { error: err.message });
                }
            }
        });

    } catch (err) {
        console.error('❌ Lỗi kết nối hoặc khởi chạy Kafka tại backend-api: ', err.message);
    }
}
startKafka();

// Hàm trung gian gọi FB (reusable)
async function executeFacebookReply(comment_id, message) {
    if (process.env.MOCK_FACEBOOK === 'true') {
        logger.info(`Calling Facebook API (MOCKED): POST /${comment_id}/comments`, { message });
        
        // Cơ chế giả lập lỗi để kiểm thử topic send_failed
        if (message.includes("fail_me")) {
            throw new Error("Simulated Facebook Graph API failure");
        }
        
        return `mock_reply_${Date.now()}`;
    } else {
        const fbUrl = `${process.env.FB_GRAPH_API_URL}/${comment_id}/comments`;
        const response = await axios.post(fbUrl, { message, access_token: process.env.FB_PAGE_ACCESS_TOKEN });
        return response.data.id;
    }
}

// Middleware log requests
app.use((req, res, next) => {
    logger.info(`Dashboard Request: ${req.method} ${req.url}`);
    next();
});

// Middleware quyền admin
function requireAdmin(req, res, next) {
    const userRole = req.headers['x-user-role']; 
    if (userRole !== 'admin') {
        return res.status(403).json({
            success: false,
            error: "Forbidden",
            message: "Chỉ quản trị viên (Admin) mới có quyền thực hiện hành động này."
        });
    }
    next();
}

// ==========================================
// CÁC ENDPOINT API THEO YÊU CẦU BÀI 1
// ==========================================

app.get('/posts', async (req, res, next) => {
    if (process.env.MOCK_FACEBOOK === 'true') {
        logger.info(`Calling Facebook API (MOCKED): GET /feed`);
        const mockPosts = [
            { id: "1001_2001", message: "Trà sữa của shop ngon tuyệt vời! Lần sau sẽ ủng hộ tiếp 🥤", created_time: new Date().toISOString() },
            { id: "1001_2002", message: "Cho em hỏi ly trà sữa trân châu hoàng kim size L giá bao nhiêu ạ?", created_time: new Date().toISOString() },
            { id: "1001_2003", message: "Giao hàng siêu chậm, đá tan hết cả rồi! Thất vọng ghê...", created_time: new Date().toISOString() }
        ];
        return res.status(200).json({
            success: true,
            data: mockPosts
        });
    }

    const fbUrl = `${process.env.FB_GRAPH_API_URL}/${process.env.FB_PAGE_ID}/feed?access_token=${process.env.FB_PAGE_ACCESS_TOKEN}`;
    
    try {
        logger.info(`Calling Facebook API: GET /feed`);
        const response = await axios.get(fbUrl);
        logger.info(`Facebook API Success: GET /feed`, { total: response.data.data?.length });
        res.status(200).json({
            success: true,
            data: response.data.data
        });
    } catch (error) {
        next(error);
    }
});

app.post('/post', requireAdmin, async (req, res, next) => {
    const { message } = req.body;
    if (!message) {
        return res.status(400).json({ success: false, error: "Bad Request", message: "Nội dung bài viết không được trống." });
    }

    if (process.env.MOCK_FACEBOOK === 'true') {
        logger.info(`Calling Facebook API (MOCKED): POST /feed`, { text: message.substring(0, 20) });
        const mockPostId = `mock_post_${Date.now()}`;
        logger.info(`Facebook API Success (MOCKED): POST /feed`, { post_id: mockPostId });
        return res.status(201).json({
            success: true,
            message: "Đăng bài thành công (MOCK)!",
            post_id: mockPostId
        });
    }

    const fbUrl = `${process.env.FB_GRAPH_API_URL}/${process.env.FB_PAGE_ID}/feed`;
    try {
        logger.info(`Calling Facebook API: POST /feed`, { text: message.substring(0, 20) });
        const response = await axios.post(fbUrl, {
            message: message,
            access_token: process.env.FB_PAGE_ACCESS_TOKEN
        });
        logger.info(`Facebook API Success: POST /feed`, { post_id: response.data.id });
        res.status(201).json({
            success: true,
            message: "Đăng bài thành công!",
            post_id: response.data.id
        });
    } catch (error) {
        next(error);
    }
});

app.get('/comments', async (req, res, next) => {
    try {
        const result = await pool.query('SELECT * FROM comments ORDER BY created_at DESC');
        res.status(200).json({
            success: true,
            data: result.rows
        });
    } catch (error) {
        next(error);
    }
});

app.post('/reply', async (req, res, next) => {
    const { command_id, comment_id, message } = req.body;

    if (!command_id || !comment_id || !message) {
        return res.status(400).json({ success: false, error: "Bad Request", message: "Thiếu thông tin command_id, comment_id hoặc message." });
    }

    try {
        const checkKey = await pool.query('SELECT status FROM idempotency_keys WHERE command_id = $1', [command_id]);
        if (checkKey.rowCount > 0) {
            logger.warn(`Idempotency trigger: Command ${command_id} đã được xử lý trước đó.`);
            return res.status(409).json({ success: false, error: "Conflict", message: "Yêu cầu này đã được xử lý, không thực hiện lại." });
        }

        const fbReplyId = await executeFacebookReply(comment_id, message);
        await pool.query("INSERT INTO idempotency_keys (command_id, status) VALUES ($1, 'processed')", [command_id]);

        logger.info(`Facebook Reply Success: ${fbReplyId}`);
        res.status(200).json({ success: true, fb_id: fbReplyId });
    } catch (error) {
        next(error);
    }
});

// ==========================================
// MIDDLEWARE XỬ LÝ LỖI CHUẨN HÓA
// ==========================================
app.use((err, req, res, next) => {
    if (err.response) {
        const fbError = err.response.data.error || {};
        logger.error(`Facebook API Error: Status ${err.response.status}`, { fbError });

        if (err.response.status === 401) {
            return res.status(401).json({
                success: false,
                error: "Unauthorized",
                message: "Mã truy cập Facebook (Page Token) không đúng hoặc đã hết hạn."
            });
        }
        if (err.response.status === 403) {
            return res.status(403).json({
                success: false,
                error: "Forbidden",
                message: "Ứng dụng chưa được cấp đủ quyền thao tác trên Facebook Page."
            });
        }
        return res.status(err.response.status).json({
            success: false,
            error: "Facebook API Error",
            message: fbError.message || "Lỗi từ nền tảng Facebook."
        });
    }

    logger.error(`Internal System Error: `, { message: err.message });
    res.status(500).json({ success: false, error: "Internal Server Error", message: "Hệ thống máy chủ nội bộ gặp sự cố." });
});

app.listen(PORT, () => {
    console.log(`🚀 Service [backend-api] đang chạy ổn định tại port ${PORT}`);
});