const { Kafka } = require('kafkajs');
const { Pool } = require('pg');
const axios = require('axios');
const winston = require('winston');
const { v4: uuidv4 } = require('uuid');
require('dotenv').config();

// 1. Cấu hình log Winston
const logger = winston.createLogger({
    level: 'info',
    format: winston.format.combine(
        winston.format.timestamp({ format: 'YYYY-MM-DD HH:mm:ss' }),
        winston.format.json()
    ),
    transports: [
        new winston.transports.Console(),
        new winston.transports.File({ filename: 'core-service.log' })
    ]
});

// 2. Kết nối Database
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
});

// 3. Cấu hình Kafka Client, Consumer và Producer
const kafka = new Kafka({
    clientId: process.env.KAFKA_CLIENT_ID || 'core-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'core-service-group' });
const producer = kafka.producer();

// 4. Khởi chạy Kafka connection (cả Consumer và Producer)
async function startKafka() {
    try {
        console.log('🔄 Đang kết nối tới Kafka Broker (Core Service Consumer & Producer)...');
        await consumer.connect();
        await producer.connect();
        console.log('✅ Kafka Consumer & Producer của Core Service kết nối thành công!');
    } catch (err) {
        console.error('❌ Lỗi kết nối Kafka: ', err.message);
    }
}
startKafka();

// 5. Hàm phân tích AI (Hỗ trợ cả Gemini thật và Mock AI thông minh)
async function analyzeComment(messageText) {
    const textLower = messageText.toLowerCase();

    // Luật phân tích Mock (Keyword-based) để dự phòng hoặc chạy local không cần API Key
    const getMockAnalysis = () => {
        let sentiment = 'NEUTRAL';
        let intent = 'GENERAL';
        let reply = '';

        if (textLower.includes('ngon') || textLower.includes('tuyệt') || textLower.includes('thích') || textLower.includes('yêu') || textLower.includes('good') || textLower.includes('chất lượng')) {
            sentiment = 'POSITIVE';
        } else if (textLower.includes('dở') || textLower.includes('chậm') || textLower.includes('tệ') || textLower.includes('ghét') || textLower.includes('thất vọng') || textLower.includes('kém') || textLower.includes('nóng') || textLower.includes('tan đá')) {
            sentiment = 'NEGATIVE';
        }

        if (textLower.includes('giá') || textLower.includes('nhiêu') || textLower.includes('tiền') || textLower.includes('đắt') || textLower.includes('rẻ') || textLower.includes('bảng giá')) {
            intent = 'PRICING';
            reply = 'Dạ chào bạn! Trà sữa bên mình có giá dao động từ 25k - 45k tùy size và topping. Cửa hàng đã nhắn tin gửi bảng giá chi tiết cho bạn rồi, bạn check inbox nhé! 🥤';
        } else if (textLower.includes('mua') || textLower.includes('ship') || textLower.includes('giao') || textLower.includes('đặt') || textLower.includes('order') || textLower.includes('lấy')) {
            intent = 'BUY';
            reply = 'Chào bạn! Cửa hàng đang có ưu đãi mua 1 tặng 1 cho đơn hàng đặt trực tiếp hôm nay. Bạn vui lòng check tin nhắn chờ từ shop để chọn vị trà sữa yêu thích nha! ⚡';
        } else if (textLower.includes('chậm') || textLower.includes('tệ') || textLower.includes('thất vọng') || textLower.includes('thiếu') || textLower.includes('nhầm') || textLower.includes('khiếu nại')) {
            intent = 'COMPLAINT';
            reply = 'Cửa hàng vô cùng xin lỗi vì trải nghiệm chưa tốt của bạn. Chúng tôi sẽ cho nhân viên liên hệ qua tin nhắn riêng ngay lập tức để giải quyết đền bù thỏa đáng cho mình ạ! 🙏';
        } else {
            intent = 'GENERAL';
            reply = sentiment === 'POSITIVE' 
                ? 'Cảm ơn bạn rất nhiều vì sự ủng hộ và phản hồi ngọt ngào này! Chúc bạn luôn vui vẻ và tiếp tục đồng hành cùng shop nha! ❤️'
                : 'Cảm ơn bạn đã quan tâm và bình luận. Nếu bạn cần hỗ trợ thêm thông tin gì, đừng ngần ngại nhắn tin trực tiếp cho shop nhé! 🥰';
        }

        return { sentiment, intent, reply };
    };

    const apiKey = process.env.GEMINI_API_KEY;
    const isMock = process.env.MOCK_AI === 'true' || !apiKey;

    if (isMock) {
        logger.info('Using Mock AI for sentiment/intent analysis.');
        return getMockAnalysis();
    }

    try {
        logger.info('Calling Gemini API for analysis...');
        const prompt = `
Hãy đóng vai trò là chuyên gia tâm lý và chăm sóc khách hàng của cửa hàng trà sữa. Phân tích bình luận của khách hàng và trả về kết quả dưới định dạng JSON duy nhất, không kèm markdown \`\`\`json hay văn bản thừa. 
JSON cần có cấu trúc:
{
  "sentiment": "POSITIVE" hoặc "NEGATIVE" hoặc "NEUTRAL",
  "intent": "PRICING" hoặc "BUY" hoặc "COMPLAINT" hoặc "GENERAL",
  "reply": "câu trả lời tự động bằng tiếng Việt, lịch sự, thân thiện, giải quyết vấn đề đúng trọng tâm"
}

Ngữ cảnh trả lời:
- PRICING: Hỏi giá -> nhắn đã gửi bảng giá chi tiết qua inbox.
- BUY: Muốn mua -> nhắn shop có ưu đãi mua 1 tặng 1, hướng dẫn check inbox.
- COMPLAINT: Khiếu nại/Chê -> chân thành xin lỗi, hứa sẽ inbox đền bù/giải quyết ngay lập tức.
- GENERAL: Bình thường -> cảm ơn lịch sự.

Bình luận của khách hàng: "${messageText}"
`;

        const geminiUrl = `https://generativelanguage.googleapis.com/v1beta/models/gemini-1.5-flash:generateContent?key=${apiKey}`;
        const response = await axios.post(geminiUrl, {
            contents: [{ parts: [{ text: prompt }] }],
            generationConfig: {
                responseMimeType: "application/json"
            }
        });

        const rawText = response.data?.candidates?.[0]?.content?.parts?.[0]?.text;
        logger.info('Gemini API raw response received', { rawText });
        
        const result = JSON.parse(rawText.trim());
        if (result.sentiment && result.intent && result.reply) {
            return {
                sentiment: result.sentiment.toUpperCase(),
                intent: result.intent.toUpperCase(),
                reply: result.reply
            };
        }
        throw new Error('Gemini response format invalid');
    } catch (err) {
        logger.error('Lỗi khi gọi Gemini API, chuyển sang dùng Mock AI:', { error: err.message });
        return getMockAnalysis();
    }
}

// 6. Khởi chạy Consumer lắng nghe raw_events
async function startConsumer() {
    // Đợi Kafka connect
    await new Promise(resolve => setTimeout(resolve, 3000));

    const KAFKA_TOPIC = process.env.KAFKA_TOPIC || 'raw_events';
    const REPLY_TOPIC = process.env.REPLY_TOPIC || 'reply_commands';

    try {
        await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: false });
        console.log(`📡 Core Service đang nghe bình luận trên topic [${KAFKA_TOPIC}]...`);

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const rawValue = message.value.toString();
                logger.info(`Core Service nhận comment từ Kafka`, { value: rawValue });

                try {
                    const comment = JSON.parse(rawValue);
                    const { comment_id, post_id, message: messageText, sender_name } = comment;

                    if (!comment_id || !messageText) {
                        logger.warn('Tin nhắn thiếu thông tin hợp lệ, bỏ qua.', { comment });
                        return;
                    }

                    console.log(`\n💬 Phát hiện bình luận mới của [${sender_name}]: "${messageText}"`);

                    // Bước A: Phân tích AI
                    console.log('🧠 Đang phân tích cảm xúc & ý định bằng AI...');
                    const analysis = await analyzeComment(messageText);
                    console.log(`🤖 AI phân loại: Cảm xúc [${analysis.sentiment}] | Ý định [${analysis.intent}]`);
                    console.log(`✍️  Câu trả lời đề xuất: "${analysis.reply}"`);

                    // Bước B: Lưu Database PostgreSQL
                    console.log('💾 Đang lưu dữ liệu bình luận vào database...');
                    await pool.query(`
                        INSERT INTO comments (comment_id, post_id, message, sentiment, intent, reply_message)
                        VALUES ($1, $2, $3, $4, $5, $6)
                        ON CONFLICT (comment_id) DO UPDATE SET
                            sentiment = EXCLUDED.sentiment,
                            intent = EXCLUDED.intent,
                            reply_message = EXCLUDED.reply_message;
                    `, [comment_id, post_id, messageText, analysis.sentiment, analysis.intent, analysis.reply]);
                    console.log('✅ Lưu Database thành công.');

                    // Bước C: Gửi "Lệnh phản hồi" (Reply Command) vào Kafka topic "reply_commands" thay vì gọi HTTP
                    const commandId = uuidv4();
                    const commandPayload = {
                        command_id: commandId,
                        comment_id: comment_id,
                        message: analysis.reply
                    };

                    console.log(`⚡ Gửi Lệnh phản hồi vào Kafka [${REPLY_TOPIC}] (Command ID: ${commandId})...`);
                    await producer.send({
                        topic: REPLY_TOPIC,
                        messages: [
                            {
                                key: commandId,
                                value: JSON.stringify(commandPayload)
                            }
                        ]
                    });
                    console.log('✅ Gửi Lệnh phản hồi thành công qua Kafka.');
                    logger.info('Đã publish Command phản hồi sang Kafka.', { command_id: commandId, reply_topic: REPLY_TOPIC });

                } catch (err) {
                    logger.error('Lỗi khi xử lý bình luận đơn lẻ tại Core Service:', { error: err.message });
                }
            }
        });
    } catch (err) {
        console.error('❌ Lỗi khởi chạy Core Service Consumer: ', err.message);
    }
}

startConsumer();
