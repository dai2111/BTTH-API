const axios = require('axios');

const API_BASE = 'http://localhost:3000';

async function runTests() {
  console.log('========================================');
  console.log('🧪 CHẠY CÁC TEST API');
  console.log('========================================\n');

  // TEST 1: TẠO BÀI VIẾT (POST /post)
  console.log('📝 TEST 1: TẠO BÀI VIẾT (POST /post)');
  console.log('─'.repeat(50));
  try {
    const response1 = await axios.post(`${API_BASE}/post`, 
      { message: 'Xin chào! Đây là bài viết tự động từ Backend API.' },
      { headers: { 'x-user-role': 'admin' } }
    );
    console.log('✅ THÀNH CÔNG');
    console.log('Response:', JSON.stringify(response1.data, null, 2));
  } catch (error) {
    console.log('❌ LỖI');
    console.log('Response:', JSON.stringify(error.response?.data, null, 2));
  }
  console.log('\n');

  // TEST 2: LẤY DANH SÁCH BÀI VIẾT (GET /posts)
  console.log('📋 TEST 2: LẤY DANH SÁCH BÀI VIẾT (GET /posts)');
  console.log('─'.repeat(50));
  try {
    const response2 = await axios.get(`${API_BASE}/posts`);
    console.log('✅ THÀNH CÔNG');
    console.log('Response:', JSON.stringify(response2.data, null, 2));
  } catch (error) {
    console.log('❌ LỖI');
    console.log('Response:', JSON.stringify(error.response?.data, null, 2));
  }
  console.log('\n');

  // TEST 3: XỬ LÝ LỖI - GỬI BODY TRỐNG (POST /post)
  console.log('⚠️  TEST 3: XỬ LÝ LỖI - GỬI BODY TRỐNG (POST /post)');
  console.log('─'.repeat(50));
  try {
    const response3 = await axios.post(`${API_BASE}/post`, 
      {},
      { headers: { 'x-user-role': 'admin' } }
    );
    console.log('Response:', JSON.stringify(response3.data, null, 2));
  } catch (error) {
    console.log('❌ LỖI - ĐỨng (XỬ LÝ LỖI ĐÚNG)');
    console.log('Response:', JSON.stringify(error.response?.data, null, 2));
  }
  console.log('\n');

  // TEST 4: XỬ LÝ LỖI - KHÔNG CÓ QUYỀN ADMIN (POST /post)
  console.log('🚫 TEST 4: XỬ LÝ LỖI - KHÔNG CÓ QUYỀN ADMIN (POST /post)');
  console.log('─'.repeat(50));
  try {
    const response4 = await axios.post(`${API_BASE}/post`, 
      { message: 'Bài viết từ user thường' },
      { headers: { 'x-user-role': 'user' } }
    );
    console.log('Response:', JSON.stringify(response4.data, null, 2));
  } catch (error) {
    console.log('❌ LỖI - Đúng (Xác thực quyền hạn)');
    console.log('Response:', JSON.stringify(error.response?.data, null, 2));
  }
  console.log('\n');

  console.log('========================================');
  console.log('✅ HOÀN THÀNH TẤT CẢ CÁC TEST');
  console.log('========================================');
}

runTests().catch(console.error);
