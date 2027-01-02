
'use strict';

require('dotenv').config();

const login = require('@haonguyendevgroup/httpfca');
const OpenAI = require('openai');
const fs = require('fs');
const path = require('path');
const axios = require('axios');
const crypto = require('crypto');
const { Transform } = require('stream');
const { pipeline } = require('stream/promises');

// =====================================
// إعدادات البوت
// =====================================

const CONFIG = {
    botName: process.env.BOT_NAME || 'Messenger Assistant',
    aiEnabled: process.env.AI_ENABLED === 'true',
    model: process.env.OPENAI_MODEL || 'gpt-4.1-mini',
    maxFileSize: 20 * 1024 * 1024,
    cooldown: 1500
};

const ROOT = __dirname;

const PATHS = {
    appState: path.join(ROOT, 'appstate.json'),
    admins: path.join(ROOT, 'database', 'admins.json'),
    inbox: path.join(ROOT, 'media', 'inbox'),
    outbox: path.join(ROOT, 'media', 'outbox')
};

// =====================================
// إنشاء المجلدات
// =====================================

[
    path.dirname(PATHS.admins),
    PATHS.inbox,
    PATHS.outbox
].forEach(dir => {
    fs.mkdirSync(dir, { recursive: true });
});

if (!fs.existsSync(PATHS.admins)) {
    fs.writeFileSync(PATHS.admins, '[]');
}

// =====================================
// الذكاء الاصطناعي
// =====================================

const ai = process.env.OPENAI_API_KEY
    ? new OpenAI({
        apiKey: process.env.OPENAI_API_KEY
    })
    : null;

const conversations = new Map();

// =====================================
// قاعدة بيانات المشرفين
// =====================================

function loadAdmins() {
    try {
        const data = JSON.parse(
            fs.readFileSync(PATHS.admins, 'utf8')
        );

        return Array.isArray(data)
            ? data.map(String)
            : [];
    } catch (error) {
        console.error('Admins database error:', error.message);
        return [];
    }
}

function saveAdmins(admins) {
    fs.writeFileSync(
        PATHS.admins,
        JSON.stringify([...new Set(admins)], null, 2)
    );
}

const admins = new Set([
    ...loadAdmins(),
    ...(process.env.ADMIN_IDS || '')
        .split(',')
        .map(id => id.trim())
        .filter(Boolean)
]);

function isAdmin(id) {
    return admins.has(String(id));
}

function addAdmin(id) {
    admins.add(String(id));
    saveAdmins([...admins]);
}

function removeAdmin(id) {
    admins.delete(String(id));
    saveAdmins([...admins]);
}

// =====================================
// أدوات مساعدة
// =====================================

function sendMessage(api, message, threadID) {
    return new Promise((resolve, reject) => {
        api.sendMessage(message, threadID, error => {
            if (error) {
                reject(error);
            } else {
                resolve();
            }
        });
    });
}

function sendAttachment(api, filePath, threadID, caption = '') {
    return new Promise((resolve, reject) => {
        const stream = fs.createReadStream(filePath);

        stream.on('error', reject);

        api.sendMessage(
            {
                body: caption,
                attachment: stream
            },
            threadID,
            error => {
                if (error) reject(error);
                else resolve();
            }
        );
    });
}

async function reply(api, threadID, text) {
    try {
        await sendMessage(api, text, threadID);
    } catch (error) {
        console.error('Send error:', error.message);
    }
}

function safeFileName(name) {
    return path.basename(String(name || ''))
        .replace(/[^a-zA-Z0-9._-]/g, '_');
}

// =====================================
// استقبال المرفقات وحفظها
// =====================================

async function downloadAttachment(attachment) {
    const url = attachment.url || attachment.previewUrl;

    if (!url) {
        return null;
    }

    let parsed;

    try {
        parsed = new URL(url);
    } catch {
        return null;
    }

    const host = parsed.hostname.toLowerCase();

    const allowed =
        host === 'facebook.com' ||
        host.endsWith('.facebook.com') ||
        host.endsWith('.fbcdn.net') ||
        host.endsWith('.fbsbx.com');

    if (parsed.protocol !== 'https:' || !allowed) {
        console.log('Blocked attachment URL');
        return null;
    }

    const response = await axios.get(url, {
        responseType: 'stream',
        timeout: 15000,
        maxRedirects: 0,
        maxContentLength: CONFIG.maxFileSize,
        headers: {
            'User-Agent': 'Mozilla/5.0'
        }
    });

    const mime = String(
        response.headers['content-type'] || ''
    ).toLowerCase();

    if (
        !mime.startsWith('image/') &&
        !mime.startsWith('application/') &&
        !mime.startsWith('video/') &&
        !mime.startsWith('audio/') &&
        !mime.startsWith('text/')
    ) {
        response.data.destroy();
        throw new Error('Unsupported attachment type');
    }

    const extFromUrl = path.extname(parsed.pathname);
    const ext = /^\.[a-zA-Z0-9]{1,8}$/.test(extFromUrl)
        ? extFromUrl
        : '';

    const filename = crypto.randomUUID() + ext;
    const destination = path.join(PATHS.inbox, filename);

    let total = 0;

    const limiter = new Transform({
        transform(chunk, encoding, callback) {
            total += chunk.length;

            if (total > CONFIG.maxFileSize) {
                callback(new Error('File exceeds size limit'));
                return;
            }

            callback(null, chunk);
        }
    });

    await pipeline(
        response.data,
        limiter,
        fs.createWriteStream(destination)
    );

    return filename;
}

async function handleAttachments(api, event) {
    const attachments = event.attachments || [];

    if (!Array.isArray(attachments) || !attachments.length) {
        return;
    }

    let result = '📎 تم استلام مرفق في رسالتك.\n';

    for (const attachment of attachments) {
        const type = attachment.type || 'unknown';
        const name = attachment.name || attachment.filename || 'غير معروف';

        result += `\nالنوع: ${type}`;
        result += `\nالاسم: ${name}`;

        try {
            const saved = await downloadAttachment(attachment);

            if (saved) {
                result += `\nتم حفظ الملف باسم: ${saved}`;
            } else {
                result += '\nلم تتوفر وصلة تحميل صالحة.';
            }
        } catch (error) {
            console.error('Attachment error:', error.message);
            result += '\nتعذر تحميل المرفق.';
        }

        result += '\n';
    }

    await reply(api, event.threadID, result);
}

// =====================================
// الذكاء الاصطناعي
// =====================================

async function askAI(threadID, question) {
    if (!ai) {
        return 'عذراً، خدمة الذكاء الاصطناعي غير مفعلة حالياً.';
    }

    let history = conversations.get(threadID) || [];

    history.push({
        role: 'user',
        content: question
    });

    // الاحتفاظ بآخر 12 رسالة
    history = history.slice(-12);

    try {
        const completion = await ai.chat.completions.create({
            model: CONFIG.model,
            messages: [
                {
                    role: 'system',
                    content:
                        `أنت مساعد ذكي داخل بوت ${CONFIG.botName}. ` +
                        'أجب باللغة العربية بشكل واضح ومفيد.'
                },
                ...history
            ],
            temperature: 0.7,
            max_tokens: 700
        });

        const answer =
            completion.choices[0]?.message?.content ||
            'لم أتمكن من إنشاء إجابة.';

        history.push({
            role: 'assistant',
            content: answer
        });

        conversations.set(threadID, history.slice(-12));

        return answer;

    } catch (error) {
        console.error('AI Error:', error.message);
        return 'حدث خطأ أثناء الاتصال بالذكاء الاصطناعي.';
    }
}

// =====================================
// قائمة الأوامر
// =====================================

function helpMenu() {
    return `
╔══════════════════════╗
     🤖 ${CONFIG.botName}
╚══════════════════════╝

📌 الأوامر العامة:

/help - قائمة الأوامر
/ping - اختبار البوت
/id - معرفة معرف المحادثة
/ai سؤالك - اسأل الذكاء الاصطناعي

👑 أوامر المشرفين:

/admins - قائمة المشرفين
/addadmin ID - إضافة مشرف
/deladmin ID - حذف مشرف
/ai on - تفعيل الذكاء الاصطناعي
/ai off - تعطيل الذكاء الاصطناعي
/sendfile اسم_الملف - إرسال ملف
/sendimage اسم_الصورة - إرسال صورة

📎 إرسال الملفات:
ضع الملفات داخل مجلد media/outbox
ثم استخدم أمر الإرسال.

💡 مثال:
/ai اشرح لي لغة JavaScript

━━━━━━━━━━━━━━━━━━━━
`;
}

// =====================================
// معالجة الأوامر
// =====================================

async function handleCommand(api, event, senderID, body) {
    const parts = body.trim().split(/\s+/);
    const command = parts[0].toLowerCase();
    const args = parts.slice(1);

    const admin = isAdmin(senderID);
    const threadID = event.threadID;

    switch (command) {

        case '/help':
        case '/مساعدة':
            return reply(api, threadID, helpMenu());

        case '/ping':
            return reply(api, threadID, '🏓 البوت يعمل بنجاح!');

        case '/id':
            return reply(
                api,
                threadID,
                `معرف المحادثة: ${threadID}\nمعرفك: ${senderID}`
            );

        case '/ai':
            if (args[0] === 'on' || args[0] === 'off') {
                if (!admin) {
                    return reply(api, threadID, '⛔ هذا الأمر للمشرفين فقط.');
                }

                CONFIG.aiEnabled = args[0] === 'on';

                return reply(
                    api,
                    threadID,
                    CONFIG.aiEnabled
                        ? '✅ تم تفعيل الذكاء الاصطناعي.'
                        : '⛔ تم تعطيل الذكاء الاصطناعي.'
                );
            }

            if (!args.length) {
                return reply(
                    api,
                    threadID,
                    `الذكاء الاصطناعي: ${CONFIG.aiEnabled ? 'يعمل' : 'متوقف'}`
                );
            }

            if (!CONFIG.aiEnabled) {
                return reply(api, threadID, 'الذكاء الاصطناعي متوقف حالياً.');
            }

            const question = args.join(' ');
            const answer = await askAI(threadID, question);

            return reply(api, threadID, answer);

        case '/admins':
            if (!admin) {
                return reply(api, threadID, '⛔ هذا الأمر للمشرفين فقط.');
            }

            return reply(
                api,
                threadID,
                '👑 قائمة المشرفين:\n' +
                [...admins].map((id, i) => `${i + 1}. ${id}`).join('\n')
            );

        case '/addadmin':
            if (!admin) {
                return reply(api, threadID, '⛔ ليس لديك صلاحية.');
            }

            if (!args[0] || !/^\d+$/.test(args[0])) {
                return reply(api, threadID, 'استخدم: /addadmin ID');
            }

            addAdmin(args[0]);

            return reply(
                api,
                threadID,
                `✅ تمت إضافة المشرف: ${args[0]}`
            );

        case '/deladmin':
            if (!admin) {
                return reply(api, threadID, '⛔ ليس لديك صلاحية.');
            }

            if (!args[0] || !/^\d+$/.test(args[0])) {
                return reply(api, threadID, 'استخدم: /deladmin ID');
            }

            if ((process.env.ADMIN_IDS || '')
                .split(',')
                .map(x => x.trim())
                .includes(args[0])) {
                return reply(
                    api,
                    threadID,
                    'لا يمكن حذف مشرف أساسي من ملف .env.'
                );
            }

            removeAdmin(args[0]);

            return reply(
                api,
                threadID,
                `✅ تم حذف المشرف: ${args[0]}`
            );

        case '/sendfile':
        case '/sendimage': {
            if (!admin) {
                return reply(api, threadID, '⛔ هذا الأمر للمشرفين فقط.');
            }

            if (!args[0]) {
                return reply(
                    api,
                    threadID,
                    'استخدم الأمر مع اسم الملف.'
                );
            }

            const filename = safeFileName(args[0]);

            if (!filename || filename !== args[0]) {
                return reply(api, threadID, 'اسم الملف غير صالح.');
            }

            const filePath = path.resolve(
                PATHS.outbox,
                filename
            );

            if (!filePath.startsWith(PATHS.outbox + path.sep)) {
                return reply(api, threadID, 'مسار الملف غير مسموح.');
            }

            if (!fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) {
                return reply(api, threadID, '❌ الملف غير موجود.');
            }

            const imageExtensions = [
                '.jpg', '.jpeg', '.png', '.gif', '.webp'
            ];

            if (
                command === '/sendimage' &&
                !imageExtensions.includes(path.extname(filename).toLowerCase())
            ) {
                return reply(api, threadID, 'هذا الملف ليس صورة مدعومة.');
            }

            try {
                await sendAttachment(
                    api,
                    filePath,
                    threadID,
                    `📎 ${filename}`
                );

                return reply(api, threadID, '✅ تم إرسال الملف.');
            } catch (error) {
                console.error('File send error:', error.message);
                return reply(api, threadID, '❌ فشل إرسال الملف.');
            }
        }

        default:
            return reply(api, threadID, '❓ أمر غير معروف. اكتب /help');
    }
}

// =====================================
// الردود التلقائية
// =====================================

async function autoReply(api, event) {
    const body = String(event.body || '').trim();
    const threadID = event.threadID;

    if (!body) return;

    const text = body.toLowerCase();

    if (text.includes('السلام عليكم')) {
        return reply(api, threadID, 'وعليكم السلام ورحمة الله وبركاته 🌹');
    }

    if (text === 'مرحبا' || text === 'اهلا' || text === 'أهلا') {
        return reply(api, threadID, 'أهلاً وسهلاً بك! 👋');
    }

    if (text === 'شكرا' || text === 'شكراً') {
        return reply(api, threadID, 'العفو، يسعدني مساعدتك ❤️');
    }

    if (CONFIG.aiEnabled && ai) {
        const answer = await askAI(threadID, body);
        return reply(api, threadID, answer);
    }

    return reply(
        api,
        threadID,
        `مرحباً بك في ${CONFIG.botName} 🤖\nاكتب /help لمعرفة الأوامر.`
    );
}

// =====================================
// استقبال الرسائل
// =====================================

const lastMessages = new Map();

async function handleMessage(api, event) {
    if (!event || !event.threadID) return;

    if (
        event.type !== 'message' &&
        event.type !== 'message_reply'
    ) {
        return;
    }

    const senderID = String(event.senderID || '');

    if (!senderID) return;

    // منع معالجة رسائل البوت نفسه
    if (senderID === String(api.getCurrentUserID())) {
        return;
    }

    const threadID = String(event.threadID);

    // منع التكرار والرسائل السريعة جداً
    const now = Date.now();
    const last = lastMessages.get(senderID + ':' + threadID) || 0;

    if (now - last < CONFIG.cooldown) return;

    lastMessages.set(senderID + ':' + threadID, now);

    const body = String(event.body || '').trim();

    console.log('----------------------------');
    console.log('New Message');
    console.log('Sender:', senderID);
    console.log('Thread:', threadID);
    console.log('Message:', body);
    console.log('----------------------------');

    // معالجة المرفقات
    if (event.attachments && event.attachments.length) {
        await handleAttachments(api, event);
    }

    // الأوامر
    if (body.startsWith('/')) {
        return handleCommand(api, event, senderID, body);
    }

    // الردود التلقائية
    return autoReply(api, event);
}

// =====================================
// تسجيل الدخول وتشغيل البوت
// =====================================

async function startBot() {
    console.log('================================');
    console.log('Starting Messenger Bot...');
    console.log('================================');

    if (!fs.existsSync(PATHS.appState)) {
        console.error('❌ appstate.json is missing!');
        process.exit(1);
    }

    let appState;

    try {
        appState = JSON.parse(
            fs.readFileSync(PATHS.appState, 'utf8')
        );

        if (!Array.isArray(appState) || !appState.length) {
            throw new Error('AppState is empty or invalid');
        }
    } catch (error) {
        console.error('AppState Error:', error.message);
        process.exit(1);
    }

    login(
        { appState },
        (error, api) => {
            if (error) {
                console.error('❌ Login failed:', error);
                return;
            }

            console.log('✅ Login successful!');
            console.log('Bot ID:', api.getCurrentUserID());
            console.log('Bot Name:', CONFIG.botName);
            console.log('AI:', CONFIG.aiEnabled ? 'ON' : 'OFF');

            api.setOptions({
                selfListen: false,
                listenEvents: false,
                logLevel: 'warn'
            });

            // حفظ الجلسة بعد تسجيل الدخول
            try {
                fs.writeFileSync(
                    PATHS.appState,
                    JSON.stringify(api.getAppState(), null, 2)
                );
            } catch (e) {
                console.error('Session save error:', e.message);
            }

            console.log('🤖 Bot is now listening for messages...');

            api.listenMqtt(async (err, event) => {
                if (err) {
                    console.error('Listener Error:', err);
                    return;
                }

                try {
                    await handleMessage(api, event);
                } catch (error) {
                    console.error('Message Handler Error:', error);
                }
            });
        }
    );
}

// =====================================
// تشغيل البرنامج
// =====================================

process.on('uncaughtException', error => {
    console.error('Uncaught Exception:', error);
});

process.on('unhandledRejection', error => {
    console.error('Unhandled Rejection:', error);
});

startBot();
