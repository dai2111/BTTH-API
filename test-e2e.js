const axios = require('axios');
const { v4: uuidv4 } = require('uuid');

const WEBHOOK_URL = 'http://localhost:3001/webhook';
const BACKEND_URL = 'http://localhost:3000';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function runE2ETests() {
    console.log('============================================================');
    console.log('🧪 BẮT ĐẦU CHẠY THỬ NGHIỆM END-TO-END TÍCH HỢP HỆ THỐNG');
    console.log('============================================================\n');

    const testComments = [
        {
            comment_id: `comment_fb_${Date.now()}_1`,
            post_id: "post_page_999",
            message: "Trà sữa ngon quá trời ơi, trân châu dai giòn sần sật thích ghê! 🥤❤️",
            sender_name: "Lê Minh Anh"
        },
        {
            comment_id: `comment_fb_${Date.now()}_2`,
            post_id: "post_page_999",
            message: "Shop ơi ly hồng trà kem cheese này giá bao nhiêu xiền thế ạ?",
            sender_name: "Trần Thế Bảo"
        },
        {
            comment_id: `comment_fb_${Date.now()}_3`,
            post_id: "post_page_999",
            message: "Ship trà sữa gì mà lâu lắc, đá tan nhạt nhẽo như nước lã, quá thất vọng! 😡",
            sender_name: "Nguyễn Khánh Vy"
        }
    ];

    // -------------------------------------------------------------
    // BƯỚC 1: Gửi các comment vào webhook-service (Chị bưu tá)
    // -------------------------------------------------------------
    console.log('📬 BƯỚC 1: Gửi 3 bình luận giả lập vào Webhook Service...');
    console.log('------------------------------------------------------------');
    for (const comment of testComments) {
        try {
            console.log(`➡️  Gửi bình luận từ [${comment.sender_name}]: "${comment.message}"`);
            const res = await axios.post(WEBHOOK_URL, comment);
            console.log(`   ✅ Phản hồi Webhook:`, res.data.message);
        } catch (err) {
            console.error(`   ❌ Lỗi gửi Webhook:`, err.response?.data || err.message);
        }
    }
    console.log('\n');

    // -------------------------------------------------------------
    // BƯỚC 2: Chờ Kafka tiêu thụ & AI phân tích
    // -------------------------------------------------------------
    const waitTime = 4000;
    console.log(`⏳ BƯỚC 2: Chờ ${waitTime/1000} giây để Kafka Broker chuyển tiếp và Core Service xử lý AI...`);
    console.log('------------------------------------------------------------');
    await sleep(waitTime);
    console.log('   ✅ Đã chờ xong.\n');

    // -------------------------------------------------------------
    // BƯỚC 3: Đọc kết quả trong Database qua backend-api
    // -------------------------------------------------------------
    console.log('💾 BƯỚC 3: Truy vấn dữ liệu đã lưu trong Database (qua GET /comments)...');
    console.log('------------------------------------------------------------');
    try {
        const res = await axios.get(`${BACKEND_URL}/comments`);
        const savedComments = res.data.data;
        console.log(`📊 Tổng số bình luận hiện có trong DB: ${savedComments.length}`);
        
        // Lấy 3 bình luận vừa mới test để in ra kết quả phân tích
        const recentComments = savedComments.filter(c => c.comment_id.startsWith(`comment_fb_`));
        console.log('\n🔍 Chi tiết 3 bình luận vừa gửi:');
        recentComments.forEach((c, index) => {
            console.log(`\n💬 [Bình luận ${index + 1}]: "${c.message}"`);
            console.log(`   🧠 AI Phân loại Cảm xúc (Sentiment): ${c.sentiment}`);
            console.log(`   🧠 AI Phân loại Ý định (Intent):     ${c.intent}`);
            console.log(`   ✍️  Ý kiến phản hồi tự động:         "${c.reply_message}"`);
        });
    } catch (err) {
        console.error('❌ Lỗi truy vấn database:', err.response?.data || err.message);
    }
    console.log('\n');

    // -------------------------------------------------------------
    // BƯỚC 4: Kiểm thử cơ chế trùng lặp Idempotent trên backend-api
    // -------------------------------------------------------------
    console.log('⚡ BƯỚC 4: Kiểm thử cơ chế chống trùng lặp (Idempotency Key)...');
    console.log('------------------------------------------------------------');
    const testCommandId = `cmd_${uuidv4()}`;
    const testReplyPayload = {
        command_id: testCommandId,
        comment_id: `comment_fb_${Date.now()}_test`,
        message: "Cảm ơn bạn đã phản hồi!"
    };

    console.log(`🔄 Lần 1: Gửi yêu cầu reply với Command ID: ${testCommandId}`);
    try {
        const res1 = await axios.post(`${BACKEND_URL}/reply`, testReplyPayload);
        console.log(`   ✅ Thành công:`, JSON.stringify(res1.data));
    } catch (err) {
        console.error(`   ❌ Lỗi:`, err.response?.data || err.message);
    }

    console.log(`🔄 Lần 2: Gửi lại chính xác yêu cầu trên (cùng Command ID)...`);
    try {
        const res2 = await axios.post(`${BACKEND_URL}/reply`, testReplyPayload);
        console.log(`   ❌ Lỗi: (Nhưng thực ra là thành công vì đáng lẽ phải bị chặn)`);
        console.log(`   Response:`, JSON.stringify(res2.data));
    } catch (err) {
        if (err.response && err.response.status === 409) {
            console.log(`   ✅ Chặn trùng lặp thành công! (Mã lỗi: 409 Conflict)`);
            console.log(`   Response:`, JSON.stringify(err.response.data));
        } else {
            console.error(`   ❌ Gặp lỗi không mong muốn:`, err.response?.data || err.message);
        }
    }

    console.log('\n============================================================');
    console.log('🎉 HOÀN THÀNH TẤT CẢ CÁC BÀI TEST TÍCH HỢP E2E');
    console.log('============================================================');
}

runE2ETests().catch(console.error);
