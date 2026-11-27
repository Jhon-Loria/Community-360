require('dotenv').config();
process.env.NODE_TLS_REJECT_UNAUTHORIZED = '0';

const express = require('express');
const cors = require('cors');
const path = require('path');
const fs = require('fs');
const http = require('http');
const { Server } = require('socket.io');
const mysql = require('mysql2/promise');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const { initializeApp, cert } = require('firebase-admin/app');
const { getFirestore } = require('firebase-admin/firestore');

// Lectura compatible con Render (/etc/secrets/) y entorno local
const firebaseKeyPath = fs.existsSync('/etc/secrets/firebase-key.json')
  ? '/etc/secrets/firebase-key.json'
  : path.join(__dirname, 'firebase-key.json');
const serviceAccount = require(firebaseKeyPath);

// Inicializar Firebase Firestore (credenciales locales fuera del frontend)
initializeApp({
  credential: cert(serviceAccount)
});
const dbFirestore = getFirestore();
dbFirestore.settings({ preferRest: true });

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// =========================================================================
// FASE 5: SERVIDOR HTTP + WEBSOCKETS (SOCKET.IO)
// =========================================================================
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

io.on('connection', (socket) => {
  console.log(`🟢 Cliente conectado vía WebSocket: ${socket.id}`);

  socket.on('disconnect', () => {
    console.log(`🔴 Cliente desconectado: ${socket.id}`);
  });
});

// Pool de conexiones seguras a TiDB Cloud (credenciales desde .env)
const pool = mysql.createPool({
  host: process.env.TIDB_HOST,
  port: Number(process.env.TIDB_PORT) || 4000,
  user: process.env.TIDB_USER,
  password: process.env.TIDB_PASSWORD,
  database: process.env.TIDB_DATABASE,
  ssl: { minVersion: 'TLSv1.2', rejectUnauthorized: false },
  waitForConnections: true,
  connectionLimit: 10
});

// Lista negra temporal de tokens cerrados (para invalidar sesiones al hacer logout)
const tokensRevocados = new Set();

// =========================================================================
// MIDDLEWARE: VALIDACIÓN DE TOKEN JWT EN ENDPOINTS REST
// =========================================================================
function verificarToken(req, res, next) {
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1]; // Formato: "Bearer <token>"

  if (!token) {
    return res.status(401).json({ error: 'Acceso denegado. No se proporcionó token de autenticación.' });
  }

  if (tokensRevocados.has(token)) {
    return res.status(401).json({ error: 'Sesión cerrada. Inicia sesión nuevamente.' });
  }

  jwt.verify(token, process.env.JWT_SECRET, (err, usuarioDecodificado) => {
    if (err) {
      return res.status(403).json({ error: 'Token inválido o expirado.' });
    }
    req.admin = usuarioDecodificado;
    req.token = token;
    next();
  });
}

// =========================================================================
// ENDPOINT 1: INICIO DE SESIÓN (PÚBLICO)
// =========================================================================
app.post('/api/auth/login', async (req, res) => {
  try {
    const { correo, password } = req.body;

    if (!correo || !password) {
      return res.status(400).json({ error: 'Debes ingresar correo y contraseña.' });
    }

    const [rows] = await pool.execute(
      'SELECT id_admin, nombre_completo, correo, password_hash, rol FROM administradores WHERE correo = ?',
      [correo.trim().toLowerCase()]
    );

    if (rows.length === 0) {
      return res.status(401).json({ error: 'Credenciales incorrectas.' });
    }

    const admin = rows[0];
    const passwordValida = await bcrypt.compare(password, admin.password_hash);

    if (!passwordValida) {
      return res.status(401).json({ error: 'Credenciales incorrectas.' });
    }

    // Generar JWT firmado con la clave del .env
    const token = jwt.sign(
      { id_admin: admin.id_admin, nombre: admin.nombre_completo, correo: admin.correo, rol: admin.rol },
      process.env.JWT_SECRET,
      { expiresIn: '2h' }
    );

    res.json({
      mensaje: 'Inicio de sesión exitoso',
      token,
      usuario: {
        id_admin: admin.id_admin,
        nombre_completo: admin.nombre_completo,
        correo: admin.correo,
        rol: admin.rol
      }
    });
  } catch (error) {
    console.error('Error en /api/auth/login:', error);
    res.status(500).json({ error: 'Error interno del servidor.' });
  }
});

// =========================================================================
// ENDPOINT 2: CIERRE DE SESIÓN (PROTEGIDO)
// =========================================================================
app.post('/api/auth/logout', verificarToken, (req, res) => {
  tokensRevocados.add(req.token);
  res.json({ mensaje: 'Sesión cerrada correctamente. Token invalidado.' });
});

// =========================================================================
// ENDPOINT 3: PERFIL DEL ADMINISTRADOR (PROTEGIDO)
// =========================================================================
app.get('/api/auth/perfil', verificarToken, (req, res) => {
  res.json({
    autenticado: true,
    admin: req.admin
  });
});

// =========================================================================
// ENDPOINT 4: RESUMEN DEL DASHBOARD DESDE TiDB CLOUD (PROTEGIDO)
// =========================================================================
app.get('/api/dashboard/resumen', verificarToken, async (req, res) => {
  try {
    const [[totales]] = await pool.execute(`
      SELECT
        (SELECT COUNT(*) FROM usuarios) AS total_usuarios,
        (SELECT COUNT(*) FROM ubicaciones) AS total_ubicaciones,
        (SELECT COUNT(*) FROM usuarios WHERE consentimiento_datos = 'no') AS usuarios_anonimizados,
        (SELECT COUNT(*) FROM usuarios WHERE estatus = 'activo') AS usuarios_activos
    `);

    res.json({
      admin: req.admin.nombre,
      datos: totales
    });
  } catch (error) {
    console.error('Error en /api/dashboard/resumen:', error);
    res.status(500).json({ error: 'Error al consultar el resumen.' });
  }
});

// =========================================================================
// FASE 4: API REST - CONSULTA DE INFORMACIÓN HISTÓRICA (TiDB CLOUD)
// =========================================================================

// 1. Listar usuarios históricos con filtros opcionales (?estatus=activo&limit=50)
app.get('/api/historico/usuarios', verificarToken, async (req, res) => {
  try {
    const { estatus, limit = 50 } = req.query;
    const limiteNum = Number(limit);

    if (isNaN(limiteNum) || limiteNum < 1 || limiteNum > 500) {
      return res.status(400).json({ error: 'El parámetro limit debe ser un número entre 1 y 500.' });
    }

    let query = 'SELECT * FROM usuarios';
    const params = [];

    if (estatus) {
      query += ' WHERE estatus = ?';
      params.push(estatus.trim().toLowerCase());
    }

    query += ` LIMIT ${limiteNum}`;
    const [rows] = await pool.execute(query, params);

    res.status(200).json({ total: rows.length, datos: rows });
  } catch (error) {
    console.error('Error en GET /api/historico/usuarios:', error);
    res.status(500).json({ error: 'Error al consultar usuarios históricos.' });
  }
});

// 2. Consultar un usuario específico por ID
app.get('/api/historico/usuarios/:id', verificarToken, async (req, res) => {
  try {
    const { id } = req.params;
    if (!id || id.trim() === '') {
      return res.status(400).json({ error: 'ID de usuario inválido.' });
    }

    const [rows] = await pool.execute('SELECT * FROM usuarios WHERE id_usuario = ?', [id]);

    if (rows.length === 0) {
      return res.status(404).json({ error: 'Usuario no encontrado.' });
    }

    res.status(200).json({ dato: rows[0] });
  } catch (error) {
    console.error('Error en GET /api/historico/usuarios/:id:', error);
    res.status(500).json({ error: 'Error al consultar el usuario.' });
  }
});

// =========================================================================
// FASE 4 Y 5: API REST - INTERACCIONES (CRUD FIRESTORE + EVENTOS WEBSOCKET)
// =========================================================================
const COLECCION_INTERACCIONES = 'interacciones';

// 3. Listar interacciones
app.get('/api/interacciones', verificarToken, async (req, res) => {
  try {
    const limite = Number(req.query.limit) || 50;
    if (isNaN(limite) || limite < 1 || limite > 200) {
      return res.status(400).json({ error: 'El parámetro limit debe estar entre 1 y 200.' });
    }

    const snapshot = await dbFirestore.collection(COLECCION_INTERACCIONES).limit(limite).get();
    const interacciones = snapshot.docs.map(doc => ({ id: doc.id, ...doc.data() }));

    res.status(200).json({ total: interacciones.length, datos: interacciones });
  } catch (error) {
    console.error('Error en GET /api/interacciones:', error);
    res.status(500).json({ error: 'Error al obtener interacciones.' });
  }
});

// 4. Obtener una interacción por ID
app.get('/api/interacciones/:id', verificarToken, async (req, res) => {
  try {
    const doc = await dbFirestore.collection(COLECCION_INTERACCIONES).doc(req.params.id).get();
    if (!doc.exists) {
      return res.status(404).json({ error: 'Interacción no encontrada.' });
    }
    res.status(200).json({ id: doc.id, ...doc.data() });
  } catch (error) {
    console.error('Error en GET /api/interacciones/:id:', error);
    res.status(500).json({ error: 'Error al obtener la interacción.' });
  }
});

// 5. Crear nueva interacción (notifica en tiempo real vía WebSocket)
app.post('/api/interacciones', verificarToken, async (req, res) => {
  try {
    const { id_usuario, tipo, comentario, fecha } = req.body;

    if (!id_usuario || !tipo || !comentario) {
      return res.status(400).json({
        error: 'Faltan campos obligatorios: id_usuario, tipo y comentario son requeridos.'
      });
    }

    const nuevaInteraccion = {
      id_usuario: String(id_usuario).trim(),
      tipo: String(tipo).trim(),
      comentario: String(comentario).trim(),
      fecha: fecha || new Date().toISOString(),
      registrado_por: req.admin.correo
    };

    const docRef = await dbFirestore.collection(COLECCION_INTERACCIONES).add(nuevaInteraccion);

    // Emitir evento en tiempo real a todos los dashboards conectados
    io.emit('interaccion_creada', { id: docRef.id, ...nuevaInteraccion });

    res.status(201).json({
      mensaje: 'Interacción creada correctamente.',
      id: docRef.id,
      dato: nuevaInteraccion
    });
  } catch (error) {
    console.error('Error en POST /api/interacciones:', error);
    res.status(500).json({ error: 'Error al crear la interacción.' });
  }
});

// 6. Actualizar interacción existente (notifica en tiempo real vía WebSocket)
app.put('/api/interacciones/:id', verificarToken, async (req, res) => {
  try {
    const docRef = dbFirestore.collection(COLECCION_INTERACCIONES).doc(req.params.id);
    const doc = await docRef.get();

    if (!doc.exists) {
      return res.status(404).json({ error: 'Interacción no encontrada.' });
    }

    const { tipo, comentario } = req.body;
    if (!tipo && !comentario) {
      return res.status(400).json({ error: 'Debes enviar al menos tipo o comentario para actualizar.' });
    }

    const cambios = { actualizado_en: new Date().toISOString() };
    if (tipo) cambios.tipo = String(tipo).trim();
    if (comentario) cambios.comentario = String(comentario).trim();

    await docRef.update(cambios);

    // Emitir evento en tiempo real a todos los dashboards conectados
    io.emit('interaccion_actualizada', { id: req.params.id, ...cambios });

    res.status(200).json({
      mensaje: 'Interacción actualizada correctamente.',
      id: req.params.id,
      cambios
    });
  } catch (error) {
    console.error('Error en PUT /api/interacciones/:id:', error);
    res.status(500).json({ error: 'Error al actualizar la interacción.' });
  }
});

// 7. Eliminar interacción (notifica en tiempo real vía WebSocket)
app.delete('/api/interacciones/:id', verificarToken, async (req, res) => {
  try {
    const docRef = dbFirestore.collection(COLECCION_INTERACCIONES).doc(req.params.id);
    const doc = await docRef.get();

    if (!doc.exists) {
      return res.status(404).json({ error: 'Interacción no encontrada.' });
    }

    await docRef.delete();

    // Emitir evento en tiempo real a todos los dashboards conectados
    io.emit('interaccion_eliminada', { id: req.params.id });

    res.status(200).json({
      mensaje: 'Interacción eliminada correctamente.',
      id: req.params.id
    });
  } catch (error) {
    console.error('Error en DELETE /api/interacciones/:id:', error);
    res.status(500).json({ error: 'Error al eliminar la interacción.' });
  }
});

// Levantar el servidor con soporte HTTP + WebSockets (compatible con Render)
const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`🚀 Servidor Community 360 + WebSockets corriendo en el puerto ${PORT}`);
});