// ============================================================
// PIZZA DA FAMÍLIA - BACKEND v6
// Node.js + Express + SSE (cliente e ADM) + Web Push
// Estado 100% em memória (sem persistência)
// + Status da Loja (aberto/fechado) com SSE público
// ============================================================

const express = require('express');
const cors = require('cors');
const crypto = require('crypto');
const webpush = require('web-push');

const app = express();
const PORT = process.env.PORT || 3000;

// ---------- Variáveis de ambiente ----------
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || 'troque-este-token-em-producao';
const VAPID_PUBLIC  = process.env.VAPID_PUBLIC  || '';
const VAPID_PRIVATE = process.env.VAPID_PRIVATE || '';
const VAPID_SUBJECT = process.env.VAPID_SUBJECT || 'mailto:contato@pizzadafamilia.com';

// ---------- Web Push ----------
let pushEnabled = false;
if (VAPID_PUBLIC && VAPID_PRIVATE) {
  webpush.setVapidDetails(VAPID_SUBJECT, VAPID_PUBLIC, VAPID_PRIVATE);
  pushEnabled = true;
  console.log('✅ Web Push habilitado');
} else {
  console.log('⚠️  Web Push desabilitado (VAPID não configurado)');
}

// ---------- CORS ----------
const ALLOWED_ORIGINS = [
  'https://pizzadafamilia.netlify.app',
  'https://pizzadafamilia-test.netlify.app',
  'https://admindafamilia.netlify.app',
  'https://admindafamilia-test.netlify.app',
  'http://localhost:3000',
  'http://localhost:5500',
  'http://127.0.0.1:5500'
];
app.use(cors({
  origin: (origin, cb) => {
    if (!origin || ALLOWED_ORIGINS.includes(origin)) return cb(null, true);
    console.warn('CORS bloqueado:', origin);
    cb(new Error('Origem não permitida'));
  }
}));
app.use(express.json({ limit: '100kb' }));

// ============================================================
// ESTADO (tudo em memória)
// ============================================================
const orders = new Map();                    // id -> order
const orderTokens = new Map();               // id -> token do cliente
const clientStreams = new Map();             // id -> Set(res)
const adminStreams = new Set();              // Set(res)
const pushSubscriptions = new Map();         // id -> subscription (cliente)
const admPushSubscriptions = new Map();      // endpoint -> subscription (ADM)
const storeStatusStreams = new Set();        // Set(res) - SSE público do status da loja
const MAX_ORDERS = 200;

// Status da loja (em memória). Default vem de env STORE_DEFAULT_OPEN (true se ausente)
let storeOpen = process.env.STORE_DEFAULT_OPEN !== 'false';
let storeUpdatedAt = new Date().toISOString();

// ============================================================
// DADOS DE NEGÓCIO (duplicados do frontend para validação)
// ============================================================
const PIZZA_SIZES = {
  pequena: { price: 30.00, maxFlavors: 2, slices: 4,  label: 'Pequena' },
  media:   { price: 40.00, maxFlavors: 2, slices: 6,  label: 'Média'   },
  grande:  { price: 50.00, maxFlavors: 2, slices: 8,  label: 'Grande'  },
  familia: { price: 60.00, maxFlavors: 3, slices: 12, label: 'Família' }
};
const BORDER_PRICE = 10.00;

const DRINKS_PRICE = {
  'Suco de Bacuri (Sem Leite)':   7.00,
  'Suco de Bacuri (Com Leite)':   9.00,
  'Suco de Cajá (Sem Leite)':     7.00,
  'Suco de Cajá (Com Leite)':     9.00,
  'Suco de Maracujá (Sem Leite)': 7.00,
  'Suco de Maracujá (Com Leite)': 9.00,
  'Suco de Goiaba (Sem Leite)':   7.00,
  'Suco de Goiaba (Com Leite)':   9.00,
  'Coca-Cola Lata':               5.00,
  'Guaraná Lata':                 5.00,
  'Coca-Cola 1,5L':               12.00
};

const NEIGHBORHOODS = {
  "Centro": 2.00,
  "Favela": 3.00,
  "Novo Horizonte": 3.00,
  "Dona Neném": 3.00,
  "Buraco D'água": 5.00,
  "Boi Morto": 7.00,
  "Tamboril": 7.00,
  "Pitombeira": 5.00,
  "Faveira": 5.00,
  "Poeirão": 3.00,
  "Lagoinha - Centro/Fio": 8.00,
  "Sol Nascente": 9.00,
  "Carrasco": 12.00,
  "Estaca Zero": 8.00,
  "Baixão do Coco": 10.00,
  "Assentamento, Portal e Barreirinha": 9.00
};

// ============================================================
// HELPERS
// ============================================================
function sendToClientStreams(orderId, payload) {
  const streams = clientStreams.get(orderId);
  if (!streams) return;
  const data = `data: ${JSON.stringify(payload)}\n\n`;
  for (const res of streams) {
    try { res.write(data); } catch { streams.delete(res); }
  }
}

function broadcastToAdmins(payload) {
  const data = `data: ${JSON.stringify(payload)}\n\n`;
  for (const res of adminStreams) {
    try { res.write(data); } catch { adminStreams.delete(res); }
  }
}

function broadcastStoreStatus() {
  const payload = {
    type: 'store_status',
    open: storeOpen,
    updatedAt: storeUpdatedAt
  };
  const data = `data: ${JSON.stringify(payload)}\n\n`;
  for (const res of storeStatusStreams) {
    try { res.write(data); } catch { storeStatusStreams.delete(res); }
  }
  console.log(`[LOJA] Status → ${storeOpen ? 'ABERTA' : 'FECHADA'} (${storeStatusStreams.size} clientes SSE)`);
}

async function sendWebPush(orderId, payload) {
  if (!pushEnabled) return;
  const sub = pushSubscriptions.get(orderId);
  if (!sub) return;
  try {
    const enriched = { ...payload, orderId };
    await webpush.sendNotification(sub, JSON.stringify(enriched));
    console.log(`📲 Push cliente enviado (${orderId.slice(0,6)})`);
  } catch (err) {
    console.warn('Falha no push cliente:', err.statusCode);
    if (err.statusCode === 404 || err.statusCode === 410) {
      pushSubscriptions.delete(orderId);
    }
  }
}

async function sendAdmPush(payload) {
  if (!pushEnabled || admPushSubscriptions.size === 0) return;
  const data = JSON.stringify(payload);
  const toDelete = [];
  for (const [endpoint, sub] of admPushSubscriptions) {
    try {
      await webpush.sendNotification(sub, data);
      console.log('📲 Push ADM enviado');
    } catch (err) {
      console.warn('Falha push ADM:', err.statusCode);
      if (err.statusCode === 404 || err.statusCode === 410) toDelete.push(endpoint);
    }
  }
  toDelete.forEach(ep => admPushSubscriptions.delete(ep));
}

function notifyClient(orderId, status, message) {
  const payload = {
    type: 'status',
    status,
    message,
    timestamp: new Date().toISOString()
  };

  // Canal 1: SSE (app aberto)
  sendToClientStreams(orderId, payload);

  // Canal 2: Web Push (app fechado)
  sendWebPush(orderId, {
    title: 'Pizza da Família 🍕',
    body: message,
    url: '/'
  });

  const hasSSE = clientStreams.has(orderId);
  const hasPush = pushSubscriptions.has(orderId);
  console.log(`[NOTIFY] ${orderId.slice(0,6)} → SSE: ${hasSSE ? '✅' : '❌'} | Push: ${hasPush ? '✅' : '❌'}`);
}

function requireAdmin(req, res, next) {
  const token = req.headers['x-admin-token'] || req.query.token;
  if (token !== ADMIN_TOKEN) return res.status(401).json({ error: 'Não autorizado' });
  next();
}

// ============================================================
// VALIDAÇÃO E RECÁLCULO SERVER-SIDE
// ============================================================
function validateOrder(body) {
  const errors = [];
  if (!body || typeof body !== 'object') {
    errors.push('Payload inválido');
    return errors;
  }
  if (!body.customer?.name) errors.push('Nome do cliente é obrigatório');
  if (!body.customer?.phone) errors.push('Telefone é obrigatório');
  if (!Array.isArray(body.items) || body.items.length === 0) errors.push('Pedido sem itens');
  const isRetirada = body.deliveryType === 'retirada';
  if (!isRetirada && !body.customer?.neighborhood) {
    errors.push('Bairro é obrigatório para entrega');
  }
  if (!isRetirada && body.customer?.neighborhood && !NEIGHBORHOODS[body.customer.neighborhood]) {
    errors.push('Bairro não atendido');
  }
  return errors;
}

function recalculateTotal(body) {
  let subtotal = 0;
  const itemsCalc = [];

  for (const item of body.items) {
    const qty = Number(item.quantity) || 0;
    if (qty <= 0) return { error: 'Quantidade inválida' };

    let unitPrice = 0;

    if (item.type === 'pizza') {
      // Encontra o tamanho pelo label ou pela chave
      const sizeKey = Object.keys(PIZZA_SIZES).find(
        k => PIZZA_SIZES[k].label === item.size || k === item.size
      );
      if (!sizeKey) return { error: `Tamanho de pizza inválido: ${item.size}` };

      unitPrice = PIZZA_SIZES[sizeKey].price;

      if (item.border && item.border !== 'Sem borda') {
        // Bordas válidas (Cheddar, Catupiry, Chocolate Branco, Chocolate Preto)
        const validBorders = ['Cheddar', 'Catupiry', 'Chocolate Branco', 'Chocolate Preto'];
        if (!validBorders.includes(item.border)) {
          return { error: `Borda inválida: ${item.border}` };
        }
        unitPrice += BORDER_PRICE;
      }
    } else if (item.type === 'drink') {
      // O frontend já envia o nome composto (Ex: "Suco de Cajá (Com Leite)")
      unitPrice = DRINKS_PRICE[item.name];
      if (unitPrice == null) {
        return { error: `Bebida desconhecida: ${item.name}` };
      }
    } else {
      return { error: `Tipo de item inválido: ${item.type}` };
    }

    const totalPrice = unitPrice * qty;
    subtotal += totalPrice;
    itemsCalc.push({ ...item, unitPrice, totalPrice, quantity: qty });
  }

  const isRetirada = body.deliveryType === 'retirada';
  const deliveryFee = isRetirada ? 0 : (NEIGHBORHOODS[body.customer.neighborhood] || 0);
  const total = subtotal + deliveryFee;

  return { subtotal, deliveryFee, total, items: itemsCalc };
}

function csvEscape(v) {
  if (v == null) return '';
  const s = String(v).replace(/"/g, '""').replace(/;/g, ',');
  return `"${s}"`;
}

// ============================================================
// ROTAS PÚBLICAS (cliente)
// ============================================================

// ---- Status da Loja (GET público) ----
app.get('/api/store-status', (req, res) => {
  res.json({ open: storeOpen, updatedAt: storeUpdatedAt });
});

// ---- Status da Loja (SSE público) ----
app.get('/api/store-status/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  // Envia o estado atual imediatamente
  res.write(`data: ${JSON.stringify({
    type: 'store_status',
    open: storeOpen,
    updatedAt: storeUpdatedAt
  })}\n\n`);

  const heartbeat = setInterval(() => res.write(': ping\n\n'), 25000);
  storeStatusStreams.add(res);
  console.log(`[SSE-LOJA] Cliente conectado. Total: ${storeStatusStreams.size}`);

  req.on('close', () => {
    clearInterval(heartbeat);
    storeStatusStreams.delete(res);
  });
});

app.post('/api/orders', (req, res) => {
  // Bloqueio server-side: loja fechada não aceita pedidos
  if (!storeOpen) {
    return res.status(503).json({ error: 'Loja fechada no momento. Voltamos em breve!' });
  }

  const errors = validateOrder(req.body);
  if (errors.length > 0) {
    return res.status(400).json({ error: 'Dados inválidos', details: errors });
  }

  const calc = recalculateTotal(req.body);
  if (calc.error) {
    return res.status(400).json({ error: calc.error });
  }

  const orderId = crypto.randomUUID();
  const clientToken = crypto.randomBytes(24).toString('hex');
  const isRetirada = req.body.deliveryType === 'retirada';

  const order = {
    id: orderId,
    createdAt: new Date().toISOString(),
    status: 'novo',
    deliveryType: req.body.deliveryType || 'entrega',
    customer: req.body.customer,
    items: calc.items,
    payment: req.body.payment,
    change: req.body.change || '',
    subtotal: calc.subtotal,
    deliveryFee: calc.deliveryFee,
    total: calc.total
  };

  orders.set(orderId, order);
  orderTokens.set(orderId, clientToken);

  // Limpa pedidos antigos entregues
  if (orders.size > MAX_ORDERS) {
    const toDelete = [];
    for (const [id, o] of orders) {
      if (o.status === 'entregue') toDelete.push(id);
      if (toDelete.length >= 30) break;
    }
    toDelete.forEach(id => {
      orders.delete(id);
      orderTokens.delete(id);
      clientStreams.delete(id);
      pushSubscriptions.delete(id);
    });
  }

  broadcastToAdmins({ type: 'new_order', order });

  sendAdmPush({
    title: '🍕 Novo pedido!',
    body: `${order.customer.name} • ${isRetirada ? 'Retirada' : order.customer.neighborhood} • R$ ${order.total.toFixed(2)}`,
    url: '/'
  }).catch(() => {});

  const local = isRetirada ? 'Retirada' : (order.customer.neighborhood || '—');
  console.log(`[NOVO] ${order.customer.name} • ${local} • R$ ${order.total.toFixed(2)}`);

  res.status(201).json({
    ok: true,
    orderId,
    clientToken,
    vapidPublicKey: pushEnabled ? VAPID_PUBLIC : null
  });
});

app.get('/api/orders/:id/stream', (req, res) => {
  const { id } = req.params;
  const token = req.query.token;
  const expected = orderTokens.get(id);
  if (!expected || token !== expected) {
    return res.status(401).json({ error: 'Token inválido' });
  }

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  const order = orders.get(id);
  if (order) {
    res.write(`data: ${JSON.stringify({
      type: 'init',
      status: order.status,
      createdAt: order.createdAt
    })}\n\n`);
  }

  const heartbeat = setInterval(() => res.write(': ping\n\n'), 25000);
  if (!clientStreams.has(id)) clientStreams.set(id, new Set());
  clientStreams.get(id).add(res);
  console.log(`[SSE-CLIENTE] ${id.slice(0,6)} conectado`);

  req.on('close', () => {
    clearInterval(heartbeat);
    const set = clientStreams.get(id);
    if (set) {
      set.delete(res);
      if (set.size === 0) clientStreams.delete(id);
    }
  });
});

app.post('/api/push/subscribe', (req, res) => {
  const { orderId, clientToken, subscription } = req.body;
  const expected = orderTokens.get(orderId);
  if (!expected || clientToken !== expected) {
    return res.status(401).json({ error: 'Token inválido' });
  }
  if (!subscription || !subscription.endpoint) {
    return res.status(400).json({ error: 'Subscription inválida' });
  }
  pushSubscriptions.set(orderId, subscription);
  console.log(`[PUSH-CLIENTE] Sub registrada (${orderId.slice(0,6)})`);
  res.json({ ok: true });
});

app.get('/api/vapid-public-key', (req, res) => {
  res.json({ key: pushEnabled ? VAPID_PUBLIC : null });
});

// ============================================================
// ROTAS PROTEGIDAS (ADM)
// ============================================================

// ---- Status da Loja (ADM) ----
app.put('/api/admin/store-status', requireAdmin, (req, res) => {
  const { open } = req.body || {};
  if (typeof open !== 'boolean') {
    return res.status(400).json({ error: 'Campo "open" deve ser booleano' });
  }
  storeOpen = open;
  storeUpdatedAt = new Date().toISOString();
  broadcastStoreStatus();
  broadcastToAdmins({
    type: 'store_status',
    open: storeOpen,
    updatedAt: storeUpdatedAt
  });
  res.json({ ok: true, open: storeOpen, updatedAt: storeUpdatedAt });
});

app.get('/api/admin/orders', requireAdmin, (req, res) => {
  const list = Array.from(orders.values())
    .sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));
  res.json(list);
});

app.get('/api/admin/orders/stream', requireAdmin, (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  const initial = Array.from(orders.values())
    .sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));
  res.write(`data: ${JSON.stringify({ type: 'init', orders: initial })}\n\n`);

  // Envia status atual da loja para sincronizar o switch
  res.write(`data: ${JSON.stringify({
    type: 'store_status',
    open: storeOpen,
    updatedAt: storeUpdatedAt
  })}\n\n`);

  const heartbeat = setInterval(() => res.write(': ping\n\n'), 25000);
  adminStreams.add(res);
  console.log(`[SSE-ADM] conectado. Total: ${adminStreams.size}`);

  req.on('close', () => {
    clearInterval(heartbeat);
    adminStreams.delete(res);
  });
});

app.patch('/api/admin/orders/:id/status', requireAdmin, (req, res) => {
  const { id } = req.params;
  const { status } = req.body;

  const validStatuses = ['novo', 'preparando', 'saiu_entrega', 'entregue'];
  if (!validStatuses.includes(status)) {
    return res.status(400).json({ error: 'Status inválido' });
  }

  const order = orders.get(id);
  if (!order) return res.status(404).json({ error: 'Pedido não encontrado' });

  order.status = status;
  order.updatedAt = new Date().toISOString();

  broadcastToAdmins({ type: 'order_updated', order });

  const isRetirada = order.deliveryType === 'retirada';
  const messages = {
    preparando:    isRetirada ? 'Seu pedido está sendo preparado! 🔥' : 'Sua pizza está no forno! 🔥',
    saiu_entrega:  isRetirada ? 'Seu pedido está pronto para retirada! 🏠' : 'Sua pizza saiu para entrega! 🛵',
    entregue:      isRetirada ? 'Pedido retirado. Bom apetite! 🍕' : 'Pedido entregue. Bom apetite! 🍕',
    novo:          'Pedido recebido!'
  };
  notifyClient(id, status, messages[status] || `Status: ${status}`);

  console.log(`[STATUS] ${id.slice(0,6)} → ${status}`);
  res.json({ ok: true, order });
});

app.post('/api/admin/orders/:id/message', requireAdmin, (req, res) => {
  const { id } = req.params;
  const { text } = req.body;
  if (!text) return res.status(400).json({ error: 'Mensagem vazia' });
  const order = orders.get(id);
  if (!order) return res.status(404).json({ error: 'Pedido não encontrado' });

  sendToClientStreams(id, { type: 'message', text });
  sendWebPush(id, { title: 'Pizza da Família 🍕', body: text, url: '/' });
  res.json({ ok: true });
});

// ---------- Limpar todos os pedidos ----------
app.delete('/api/admin/orders', requireAdmin, (req, res) => {
  const count = orders.size;
  orders.clear();
  orderTokens.clear();
  clientStreams.clear();
  pushSubscriptions.clear();
  broadcastToAdmins({ type: 'all_cleared' });
  console.log(`[LIMPEZA] ${count} pedidos removidos`);
  res.json({ ok: true, cleared: count });
});

// ---------- Excluir um pedido específico ----------
app.delete('/api/admin/orders/:id', requireAdmin, (req, res) => {
  const { id } = req.params;
  const order = orders.get(id);

  if (!order) {
    return res.status(404).json({ error: 'Pedido não encontrado' });
  }

  const streams = clientStreams.get(id);
  if (streams) {
    const data = `data: ${JSON.stringify({ type: 'order_cancelled' })}\n\n`;
    for (const clientRes of streams) {
      try { clientRes.write(data); clientRes.end(); } catch {}
    }
    clientStreams.delete(id);
  }

  orders.delete(id);
  orderTokens.delete(id);
  pushSubscriptions.delete(id);

  broadcastToAdmins({ type: 'order_removed', orderId: id });

  console.log(`[EXCLUSAO] Pedido ${id.slice(0,6)} removido`);
  res.json({ ok: true, removed: id });
});

// ---------- Exportar CSV ----------
app.get('/api/admin/orders/export', requireAdmin, (req, res) => {
  const list = Array.from(orders.values())
    .sort((a, b) => new Date(a.createdAt) - new Date(b.createdAt));

  const headers = [
    'ID', 'Data', 'Hora', 'Status', 'Tipo',
    'Cliente', 'Telefone', 'Bairro', 'Rua', 'Número', 'Complemento', 'Referência',
    'Itens', 'Qtd Itens', 'Subtotal', 'Frete', 'Total',
    'Pagamento', 'Troco',
    'Criado em', 'Atualizado em'
  ];

  const rows = list.map(o => {
    const created = new Date(o.createdAt);

    const itens = (o.items || []).map(i => {
      let s = `${i.quantity}x ${i.type === 'pizza' ? 'Pizza ' : ''}${i.name}`;
      if (i.size) s += ` (${i.size})`;
      if (i.flavors && i.flavors.length > 1) s += ` [${i.flavors.join(' + ')}]`;
      if (i.border && i.border !== 'Sem borda') s += ` +borda ${i.border}`;
      if (i.obs) s += ` obs: ${i.obs}`;
      return s;
    }).join(' | ');

    const qtdItens = (o.items || []).reduce((s, i) => s + (i.quantity || 0), 0);

    return [
      o.id,
      created.toLocaleDateString('pt-BR'),
      created.toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit' }),
      o.status,
      o.deliveryType || 'entrega',
      o.customer?.name || '',
      o.customer?.phone || '',
      o.customer?.neighborhood || '',
      o.customer?.street || '',
      o.customer?.number || '',
      o.customer?.complement || '',
      o.customer?.reference || '',
      itens,
      qtdItens,
      (o.subtotal || 0).toFixed(2).replace('.', ','),
      (o.deliveryFee || 0).toFixed(2).replace('.', ','),
      (o.total || 0).toFixed(2).replace('.', ','),
      o.payment || '',
      o.change || '',
      o.createdAt,
      o.updatedAt || ''
    ].map(csvEscape).join(';');
  });

  const csv = '\uFEFF' + [headers.map(csvEscape).join(';'), ...rows].join('\r\n');
  const filename = `relatorio-pizza-${new Date().toISOString().slice(0,10)}.csv`;

  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(csv);

  console.log(`[EXPORT] CSV com ${list.length} pedidos`);
});

// ---------- Push do ADM ----------
app.post('/api/admin/push/subscribe', requireAdmin, (req, res) => {
  const { subscription } = req.body;
  if (!subscription || !subscription.endpoint) {
    return res.status(400).json({ error: 'Subscription inválida' });
  }
  admPushSubscriptions.set(subscription.endpoint, subscription);
  console.log(`[PUSH-ADM] Sub registrada (${admPushSubscriptions.size} total)`);
  res.json({ ok: true });
});

// ============================================================
// HEALTH
// ============================================================
app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    uptime: process.uptime(),
    orders: orders.size,
    orderTokens: orderTokens.size,
    adminStreams: adminStreams.size,
    clientStreams: clientStreams.size,
    storeStatusStreams: storeStatusStreams.size,
    storeOpen: storeOpen,
    storeUpdatedAt: storeUpdatedAt,
    pushClientSubs: pushSubscriptions.size,
    admPushSubs: admPushSubscriptions.size,
    push: pushEnabled
  });
});

// ============================================================
// START
// ============================================================
app.listen(PORT, () => {
  console.log(`🍕 Backend Pizza da Família v6 (sem persistência) na porta ${PORT}`);
  console.log(`🏪 Loja iniciada como: ${storeOpen ? 'ABERTA' : 'FECHADA'} (STORE_DEFAULT_OPEN=${process.env.STORE_DEFAULT_OPEN ?? 'não definido'})`);
});
