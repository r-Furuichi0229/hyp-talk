const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static('public'));

let waitingUsers = [];

// 通報によるブロックペアを管理するMap（キー: "ID1|ID2", 値: ブロック解除時刻）
const blockedPairs = new Map();
const BLOCK_DURATION_MS = 24 * 60 * 60 * 1000; // 24時間ブロック

// ユーザーの識別キーを取得（ネット公開時はIPアドレス、ローカル開発時はソケットIDも併用）
function getUserKey(socket) {
  const forwarded = socket.handshake.headers['x-forwarded-for'];
  const ip = forwarded ? forwarded.split(',')[0].trim() : socket.handshake.address;
  // ローカル（同一PCの別タブ）でテストしやすいよう、ソケットIDも記録対象にする
  return { ip, socketId: socket.id };
}

// 2人がブロック関係にあるかチェック
function isBlocked(userA, userB) {
  const now = Date.now();
  const keysToCheck = [
    `${userA.id}|${userB.id}`,
    `${userB.id}|${userA.id}`
  ];

  // IPアドレスが異なる実ユーザー同士の場合はIPペアでも判定
  if (userA.clientIp && userB.clientIp && userA.clientIp !== userB.clientIp) {
    keysToCheck.push(`${userA.clientIp}|${userB.clientIp}`);
    keysToCheck.push(`${userB.clientIp}|${userA.clientIp}`);
  }

  for (const key of keysToCheck) {
    const expireAt = blockedPairs.get(key);
    if (expireAt) {
      if (now < expireAt) {
        return true; // ブロック有効期間中
      } else {
        blockedPairs.delete(key); // 期限切れなら削除
      }
    }
  }
  return false;
}

// 2人の希望条件が互いに一致するかを判定
function isMatch(userA, userB) {
  // ブロック関係にある場合はマッチングさせない
  if (isBlocked(userA, userB)) {
    return false;
  }

  const checkCondition = (me, target) => {
    if (me.filter === 'same') {
      return me.character === target.character;
    }
    if (me.filter === 'diff') {
      return me.character !== target.character;
    }
    return true;
  };

  return checkCondition(userA, userB) && checkCondition(userB, userA);
}

io.on('connection', (socket) => {
  const { ip } = getUserKey(socket);
  socket.clientIp = ip;
  console.log('接続:', socket.id);

  // 1. マッチング開始リクエスト
  socket.on('find_partner', (data) => {
    if (waitingUsers.some(u => u.id === socket.id)) return;

    const nickname = (data && data.nickname && data.nickname.trim()) ? data.nickname.trim() : '名無しさん';
    const character = (data && data.character) ? data.character : '箱推し';
    const filter = (data && data.filter) ? data.filter : 'any';

    socket.nickname = nickname;
    socket.character = character;
    socket.filter = filter;
    socket.partnerSocket = null;

    const partnerIndex = waitingUsers.findIndex(partner => isMatch(socket, partner));

    if (partnerIndex !== -1) {
      const partner = waitingUsers.splice(partnerIndex, 1)[0];

      const roomId = `${partner.id}#${socket.id}`;
      socket.join(roomId);
      partner.join(roomId);

      socket.roomId = roomId;
      partner.roomId = roomId;

      // 通報時に相手の情報を参照できるよう互いの参照を保持
      socket.partnerSocket = partner;
      partner.partnerSocket = socket;

      socket.emit('matched', {
        partnerName: partner.nickname,
        partnerChar: partner.character
      });
      partner.emit('matched', {
        partnerName: socket.nickname,
        partnerChar: socket.character
      });
      console.log(`マッチング成立: ${partner.nickname}(${partner.character}) & ${socket.nickname}(${socket.character})`);
    } else {
      waitingUsers.push(socket);
      socket.emit('waiting');
      console.log(`待機中(${waitingUsers.length}人目): ${socket.nickname} [${socket.character} / 条件:${socket.filter}]`);
    }
  });

  // 待機キャンセル処理
  socket.on('cancel_waiting', () => {
    const beforeLen = waitingUsers.length;
    waitingUsers = waitingUsers.filter(u => u.id !== socket.id);
    if (waitingUsers.length < beforeLen) {
      console.log(`待機キャンセル: ${socket.nickname}`);
    }
  });

  // 2. メッセージ送信
  socket.on('send_message', (text) => {
    if (!socket.roomId) return;
    socket.to(socket.roomId).emit('receive_message', text);
  });

  // 3. 入力中ステータスの通知
  socket.on('typing', (isTyping) => {
    if (!socket.roomId) return;
    socket.to(socket.roomId).emit('partner_typing', isTyping);
  });

  // ★新規追加：通報＆ブロック処理
  socket.on('report_partner', (reason) => {
    if (!socket.roomId) return;

    const roomId = socket.roomId;
    const partner = socket.partnerSocket;
    const expireAt = Date.now() + BLOCK_DURATION_MS;

    // ブロックリストへ登録
    if (partner) {
      blockedPairs.set(`${socket.id}|${partner.id}`, expireAt);
      if (socket.clientIp && partner.clientIp && socket.clientIp !== partner.clientIp) {
        blockedPairs.set(`${socket.clientIp}|${partner.clientIp}`, expireAt);
      }

      console.log(`【通報ログ】通報者: ${socket.nickname}(${socket.id}) -> 対象: ${partner.nickname}(${partner.id}) / 理由: ${reason || '指定なし'}`);

      // 相手側には通常の退出と同じように終了通知を送る（逆恨み防止のため通報されたことは伏せる）
      partner.emit('partner_left');
      partner.leave(roomId);
      partner.roomId = null;
      partner.partnerSocket = null;
    }

    // 自分側のルームも解散して完了通知
    socket.leave(roomId);
    socket.roomId = null;
    socket.partnerSocket = null;
    socket.emit('report_completed');
  });

  // 4. 退出
  socket.on('leave_room', () => {
    handleDisconnectOrLeave(socket);
  });

  // 5. 切断
  socket.on('disconnect', () => {
    handleDisconnectOrLeave(socket);
  });
});

function handleDisconnectOrLeave(socket) {
  waitingUsers = waitingUsers.filter(u => u.id !== socket.id);

  if (socket.roomId) {
    const roomId = socket.roomId;
    socket.to(roomId).emit('partner_left');
    socket.leave(roomId);
    socket.roomId = null;
    if (socket.partnerSocket) {
      socket.partnerSocket.roomId = null;
      socket.partnerSocket.partnerSocket = null;
      socket.partnerSocket = null;
    }
  }
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`サーバー起動: http://localhost:${PORT}`);
});