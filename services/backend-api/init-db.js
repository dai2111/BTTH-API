const { Pool } = require('pg');

async function initDB(pool) {
    const createCommentsTable = `
        CREATE TABLE IF NOT EXISTS comments (
            id SERIAL PRIMARY KEY,
            comment_id VARCHAR(255) UNIQUE NOT NULL,
            post_id VARCHAR(255),
            message TEXT,
            sentiment VARCHAR(50),
            intent VARCHAR(50),
            reply_message TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    `;

    const createIdempotencyTable = `
        CREATE TABLE IF NOT EXISTS idempotency_keys (
            command_id VARCHAR(255) PRIMARY KEY,
            status VARCHAR(50) NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    `;

    const upgradeCommentsTable = `
        ALTER TABLE comments ADD COLUMN IF NOT EXISTS sentiment VARCHAR(50);
        ALTER TABLE comments ADD COLUMN IF NOT EXISTS intent VARCHAR(50);
        ALTER TABLE comments ADD COLUMN IF NOT EXISTS reply_message TEXT;
        ALTER TABLE comments ADD COLUMN IF NOT EXISTS post_id VARCHAR(255);
        ALTER TABLE comments ADD COLUMN IF NOT EXISTS message TEXT;
    `;

    try {
        console.log('🔄 Đang kiểm tra và khởi tạo cấu trúc bảng Database...');
        await pool.query(createCommentsTable);
        console.log('✅ Bảng [comments] đã sẵn sàng.');

        // Nâng cấp bảng comments nếu đã tồn tại từ trước nhưng thiếu cột
        await pool.query(upgradeCommentsTable);
        console.log('✅ Cấu trúc bảng [comments] đã được đồng bộ cột.');

        await pool.query(createIdempotencyTable);
        console.log('✅ Bảng [idempotency_keys] đã sẵn sàng.');
    } catch (err) {
        console.error('❌ Lỗi khi khởi tạo database: ', err.message);
        throw err;
    }
}

module.exports = { initDB };
