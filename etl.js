require('dotenv').config();
const fs = require('fs');
const path = require('path');
const csv = require('csv-parser');
const mysql = require('mysql2/promise');
const { initializeApp, cert } = require('firebase-admin/app');
const { getFirestore } = require('firebase-admin/firestore');

// Inicializar Firebase Admin
const serviceAccount = require('./firebase-key.json');
initializeApp({
  credential: cert(serviceAccount)
});
const dbFirestore = getFirestore();

// Función auxiliar para leer CSV (limpia BOM invisible y detecta separador)
function leerCSV(ruta) {
  return new Promise((resolve, reject) => {
    const primeraLinea = fs.readFileSync(ruta, 'utf8').split(/\r?\n/)[0];
    const separador = primeraLinea.includes(';') && !primeraLinea.includes(',') ? ';' : ',';
    const resultados = [];
    fs.createReadStream(ruta)
      .pipe(csv({
        separator: separador,
        mapHeaders: ({ header }) => header.replace(/^\uFEFF/, '').trim()
      }))
      .on('data', (data) => resultados.push(data))
      .on('end', () => resolve(resultados))
      .on('error', (err) => reject(err));
  });
}

// Convertir fecha DD/MM/YYYY a YYYY-MM-DD
function formatearFechaISO(fechaStr) {
  if (!fechaStr) return null;
  const partes = fechaStr.trim().split('/');
  if (partes.length === 3) {
    const [dia, mes, anio] = partes;
    return `${anio}-${mes.padStart(2, '0')}-${dia.padStart(2, '0')}`;
  }
  return fechaStr.trim();
}

// Escritura por lotes en Firestore (límite 500 por batch)
async function guardarEnLotesFirestore(coleccion, registros, campoId) {
  const tamanoLote = 400;
  for (let i = 0; i < registros.length; i += tamanoLote) {
    const lote = registros.slice(i, i + tamanoLote);
    const batch = dbFirestore.batch();
    for (const item of lote) {
      const ref = dbFirestore.collection(coleccion).doc(String(item[campoId]));
      batch.set(ref, item);
    }
    await batch.commit();
  }
}

async function ejecutarETL() {
  console.log('=== INICIANDO PROCESO ETL - COMMUNITY 360 ===\n');

  // Leer archivos originales
  const usuariosRaw = await leerCSV(path.join(__dirname, 'data', 'comunidad_virtual_usuarios.csv'));
  const interaccionesRaw = await leerCSV(path.join(__dirname, 'data', 'comunidad_virtual_1000_interacciones.csv'));

  console.log(`Registros leídos -> Usuarios: ${usuariosRaw.length} | Interacciones: ${interaccionesRaw.length}`);

  // =========================================================================
  // ETAPA 1: ELIMINACIÓN DE DUPLICADOS
  // =========================================================================
  const usuariosUnicosMap = new Map();
  const aliasVistos = new Set();
  let dupUsuarios = 0;

  for (const u of usuariosRaw) {
    const id = u.id_usuario?.trim();
    const alias = u.alias?.trim();
    if (!id || usuariosUnicosMap.has(id) || aliasVistos.has(alias)) {
      dupUsuarios++;
      continue;
    }
    usuariosUnicosMap.set(id, u);
    aliasVistos.add(alias);
  }

  const interaccionesUnicasMap = new Map();
  let dupInteracciones = 0;

  for (const inter of interaccionesRaw) {
    const id = inter.id_interaccion?.trim();
    if (!id || interaccionesUnicasMap.has(id)) {
      dupInteracciones++;
      continue;
    }
    interaccionesUnicasMap.set(id, inter);
  }
  console.log(`[Etapa 1] Duplicados eliminados -> Usuarios: ${dupUsuarios} | Interacciones: ${dupInteracciones}`);

  // =========================================================================
  // ETAPAS 2, 3, 4 y 6 (USUARIOS): Nulos, Estandarización, Tipos y Privacidad
  // =========================================================================
  const usuariosLimpios = [];
  const consentimientoPorUsuario = new Map();
  let usuariosAnonimizados = 0;

  for (const u of usuariosUnicosMap.values()) {
    const consentimiento = (u.consentimiento_datos || '').trim().toLowerCase() === 'si' ? 'si' : 'no';
    const idUsuario = u.id_usuario.trim();
    consentimientoPorUsuario.set(idUsuario, consentimiento);

    // Etapa 6: Privacidad (eliminar datos geográficos si consentimiento = 'no')
    let pais = null, estado = null, ciudad = null, zona_horaria = null, latitud = null, longitud = null;
    if (consentimiento === 'si') {
      pais = u.pais?.trim() || null;
      estado = u.estado?.trim() || null;
      ciudad = u.ciudad?.trim() || null;
      zona_horaria = u.zona_horaria?.trim() || null;
      latitud = u.latitud && u.latitud.trim() !== '' ? parseFloat(u.latitud) : null;
      longitud = u.longitud && u.longitud.trim() !== '' ? parseFloat(u.longitud) : null;
    } else {
      usuariosAnonimizados++;
    }

    usuariosLimpios.push({
      id_usuario: idUsuario,
      alias: u.alias.trim(),
      fecha_ingreso: formatearFechaISO(u.fecha_ingreso),
      pais,
      estado,
      ciudad,
      zona_horaria,
      latitud: Number.isNaN(latitud) ? null : latitud,
      longitud: Number.isNaN(longitud) ? null : longitud,
      rango_edad: u.rango_edad.trim(),
      especie_fursona: u.especie_fursona.trim(),
      interes_principal: u.interes_principal.trim(),
      plataforma_principal: u.plataforma_principal.trim(),
      es_artista: parseInt(u.es_artista, 10) === 1 ? 1 : 0,
      mensajes_30d: parseInt(u.mensajes_30d, 10) || 0,
      reacciones_30d: parseInt(u.reacciones_30d, 10) || 0,
      eventos_asistidos: parseInt(u.eventos_asistidos, 10) || 0,
      comisiones_compradas: parseInt(u.comisiones_compradas, 10) || 0,
      sentimiento_promedio: parseFloat(u.sentimiento_promedio) || 0.0,
      ultima_actividad: formatearFechaISO(u.ultima_actividad),
      estatus: u.estatus.trim().toLowerCase(),
      consentimiento_datos: consentimiento
    });
  }

  // =========================================================================
  // ETAPAS 2, 3, 4, 5 y 6 (INTERACCIONES): Limpieza + Integridad Referencial
  // =========================================================================
  const interaccionesValidas = [];
  const interaccionesCuarentena = [];
  let textosNulosNormalizados = 0;

  for (const row of interaccionesUnicasMap.values()) {
    const idInteraccion = row.id_interaccion.trim();
    const idUsuario = row.id_usuario.trim();
    const tipo = row.tipo.trim().toLowerCase();

    // Etapa 2: Normalizar texto y longitud_texto en reacciones
    let texto = row.texto && row.texto.trim() !== '' ? row.texto.trim() : null;
    let longitudTexto = parseInt(row.longitud_texto, 10) || 0;
    if (tipo === 'reaccion' || texto === null) {
      texto = null;
      if (longitudTexto > 0) textosNulosNormalizados++;
      longitudTexto = 0;
    }

    // Etapa 3: Separar campo multivaluado etiquetas (split por '|')
    const etiquetas = row.etiquetas && row.etiquetas.trim() !== ''
      ? row.etiquetas.split('|').map((e) => e.trim().toLowerCase()).filter(Boolean)
      : [];

    // Etapa 5: Verificar integridad referencial contra usuarios válidos
    if (!consentimientoPorUsuario.has(idUsuario)) {
      interaccionesCuarentena.push({
        id_interaccion: idInteraccion,
        id_usuario_reportado: idUsuario,
        motivo_rechazo: 'INTEGRIDAD_REFERENCIAL_FALLIDA: id_usuario no existe en el padrón oficial',
        fecha_deteccion: new Date().toISOString(),
        datos_originales: {
          timestamp: row.timestamp?.trim() || null,
          canal: row.canal?.trim() || null,
          tipo,
          tema: row.tema?.trim() || null,
          sentimiento: parseFloat(row.sentimiento) || 0.0,
          etiquetas
        }
      });
      continue;
    }

    // Etapa 6: Propagar privacidad a interacciones
    const tieneConsentimiento = consentimientoPorUsuario.get(idUsuario) === 'si';
    const ubicacion = (tieneConsentimiento && row.pais?.trim())
      ? {
          pais: row.pais.trim(),
          estado: row.estado?.trim() || null,
          ciudad: row.ciudad?.trim() || null
        }
      : null;

    interaccionesValidas.push({
      id_interaccion: idInteraccion,
      id_usuario: idUsuario,
      timestamp: row.timestamp.trim(),
      canal: row.canal.trim(),
      tipo,
      texto,
      tema: row.tema.trim().toLowerCase(),
      sentimiento: parseFloat(row.sentimiento) || 0.0,
      idioma: (row.idioma || 'es').trim().toLowerCase(),
      ubicacion,
      dispositivo: row.dispositivo.trim(),
      longitud_texto: longitudTexto,
      reacciones_recibidas: parseInt(row.reacciones_recibidas, 10) || 0,
      etiquetas
    });
  }

  console.log(`[Etapas 2-6] Usuarios anonimizados (consentimiento='no'): ${usuariosAnonimizados}`);
  console.log(`[Etapas 2-6] Reacciones con longitud_texto corregida a 0: ${textosNulosNormalizados}`);
  console.log(`[Etapas 2-6] Interacciones válidas: ${interaccionesValidas.length} | Huérfanas (cuarentena): ${interaccionesCuarentena.length}`);

  // =========================================================================
  // ETAPA 7: EXPORTACIÓN LOCAL DE ARCHIVOS DEPURADOS PARA AUDITORÍA
  // =========================================================================
  const dirOutput = path.join(__dirname, 'output');
  if (!fs.existsSync(dirOutput)) fs.mkdirSync(dirOutput);

  fs.writeFileSync(path.join(dirOutput, 'usuarios_limpios.json'), JSON.stringify(usuariosLimpios, null, 2));
  fs.writeFileSync(path.join(dirOutput, 'interacciones_validas.json'), JSON.stringify(interaccionesValidas, null, 2));
  fs.writeFileSync(path.join(dirOutput, 'interacciones_cuarentena.json'), JSON.stringify(interaccionesCuarentena, null, 2));
  console.log('[Etapa 7] Archivos depurados exportados correctamente en /output/');

  // =========================================================================
  // ETAPA 8A: CARGA EN TiDB CLOUD SERVERLESS (SQL NORMALIZADO)
  // =========================================================================
  console.log('\n[Etapa 8A] Conectando a TiDB Cloud Serverless...');
  const conn = await mysql.createConnection({
    host: process.env.TIDB_HOST,
    port: Number(process.env.TIDB_PORT) || 4000,
    user: process.env.TIDB_USER,
    password: process.env.TIDB_PASSWORD,
    ssl: { minVersion: 'TLSv1.2', rejectUnauthorized: true }
  });

  await conn.query(`CREATE DATABASE IF NOT EXISTS ${process.env.TIDB_DATABASE}`);
  await conn.query(`USE ${process.env.TIDB_DATABASE}`);

  // Crear tablas normalizadas (esquema aprobado de Fase 1)
  await conn.query(`CREATE TABLE IF NOT EXISTS paises (id_pais INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(60) NOT NULL UNIQUE)`);
  await conn.query(`CREATE TABLE IF NOT EXISTS estados (id_estado INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(80) NOT NULL UNIQUE)`);
  await conn.query(`CREATE TABLE IF NOT EXISTS ciudades (id_ciudad INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(80) NOT NULL UNIQUE)`);
  await conn.query(`CREATE TABLE IF NOT EXISTS zonas_horarias (id_zona_horaria INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(60) NOT NULL UNIQUE)`);
  await conn.query(`CREATE TABLE IF NOT EXISTS cat_especies (id_especie INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(30) NOT NULL UNIQUE)`);
  await conn.query(`CREATE TABLE IF NOT EXISTS cat_intereses (id_interes INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(40) NOT NULL UNIQUE)`);
  await conn.query(`CREATE TABLE IF NOT EXISTS cat_plataformas (id_plataforma INT AUTO_INCREMENT PRIMARY KEY, nombre VARCHAR(25) NOT NULL UNIQUE)`);

  await conn.query(`
    CREATE TABLE IF NOT EXISTS ubicaciones (
      id_ubicacion INT AUTO_INCREMENT PRIMARY KEY,
      id_pais INT NOT NULL,
      id_estado INT NOT NULL,
      id_ciudad INT NOT NULL,
      id_zona_horaria INT NOT NULL,
      latitud DECIMAL(10,6) NULL,
      longitud DECIMAL(10,6) NULL,
      FOREIGN KEY (id_pais) REFERENCES paises(id_pais),
      FOREIGN KEY (id_estado) REFERENCES estados(id_estado),
      FOREIGN KEY (id_ciudad) REFERENCES ciudades(id_ciudad),
      FOREIGN KEY (id_zona_horaria) REFERENCES zonas_horarias(id_zona_horaria)
    )
  `);

  await conn.query(`
    CREATE TABLE IF NOT EXISTS usuarios (
      id_usuario VARCHAR(10) PRIMARY KEY,
      alias VARCHAR(50) NOT NULL UNIQUE,
      fecha_ingreso DATE NOT NULL,
      id_ubicacion INT NULL,
      rango_edad VARCHAR(15) NOT NULL,
      id_especie INT NOT NULL,
      id_interes INT NOT NULL,
      id_plataforma INT NOT NULL,
      es_artista TINYINT(1) NOT NULL DEFAULT 0,
      mensajes_30d INT NOT NULL DEFAULT 0,
      reacciones_30d INT NOT NULL DEFAULT 0,
      eventos_asistidos INT NOT NULL DEFAULT 0,
      comisiones_compradas INT NOT NULL DEFAULT 0,
      sentimiento_promedio DECIMAL(4,3) NOT NULL DEFAULT 0.000,
      ultima_actividad DATE NOT NULL,
      estatus ENUM('activo', 'en_riesgo', 'inactivo') NOT NULL,
      consentimiento_datos ENUM('si', 'no') NOT NULL,
      FOREIGN KEY (id_ubicacion) REFERENCES ubicaciones(id_ubicacion),
      FOREIGN KEY (id_especie) REFERENCES cat_especies(id_especie),
      FOREIGN KEY (id_interes) REFERENCES cat_intereses(id_interes),
      FOREIGN KEY (id_plataforma) REFERENCES cat_plataformas(id_plataforma)
    )
  `);

  await conn.query(`
    CREATE TABLE IF NOT EXISTS administradores (
      id_admin INT AUTO_INCREMENT PRIMARY KEY,
      nombre_completo VARCHAR(100) NOT NULL,
      correo VARCHAR(100) NOT NULL UNIQUE,
      password_hash VARCHAR(255) NOT NULL,
      rol VARCHAR(30) NOT NULL DEFAULT 'analista',
      creado_en TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
  `);

  // Helper para insertar/obtener ID de catálogos
  const cacheCatalogos = {
    paises: new Map(), estados: new Map(), ciudades: new Map(),
    zonas_horarias: new Map(), cat_especies: new Map(),
    cat_intereses: new Map(), cat_plataformas: new Map()
  };

  async function obtenerOInsertarCatalogo(tabla, colId, valor) {
    if (cacheCatalogos[tabla].has(valor)) return cacheCatalogos[tabla].get(valor);
    await conn.execute(`INSERT IGNORE INTO ${tabla} (nombre) VALUES (?)`, [valor]);
    const [rows] = await conn.execute(`SELECT ${colId} AS id FROM ${tabla} WHERE nombre = ?`, [valor]);
    const id = rows[0].id;
    cacheCatalogos[tabla].set(valor, id);
    return id;
  }

  console.log('Insertando catálogos y usuarios en TiDB Cloud...');
  for (const u of usuariosLimpios) {
    let idUbicacion = null;

    if (u.consentimiento_datos === 'si' && u.pais) {
      const idPais = await obtenerOInsertarCatalogo('paises', 'id_pais', u.pais);
      const idEstado = await obtenerOInsertarCatalogo('estados', 'id_estado', u.estado);
      const idCiudad = await obtenerOInsertarCatalogo('ciudades', 'id_ciudad', u.ciudad);
      const idZona = await obtenerOInsertarCatalogo('zonas_horarias', 'id_zona_horaria', u.zona_horaria);

      const [resUb] = await conn.execute(
        `INSERT INTO ubicaciones (id_pais, id_estado, id_ciudad, id_zona_horaria, latitud, longitud) VALUES (?, ?, ?, ?, ?, ?)`,
        [idPais, idEstado, idCiudad, idZona, u.latitud, u.longitud]
      );
      idUbicacion = resUb.insertId;
    }

    const idEspecie = await obtenerOInsertarCatalogo('cat_especies', 'id_especie', u.especie_fursona);
    const idInteres = await obtenerOInsertarCatalogo('cat_intereses', 'id_interes', u.interes_principal);
    const idPlataforma = await obtenerOInsertarCatalogo('cat_plataformas', 'id_plataforma', u.plataforma_principal);

    await conn.execute(
      `INSERT INTO usuarios (
        id_usuario, alias, fecha_ingreso, id_ubicacion, rango_edad,
        id_especie, id_interes, id_plataforma, es_artista, mensajes_30d,
        reacciones_30d, eventos_asistidos, comisiones_compradas,
        sentimiento_promedio, ultima_actividad, estatus, consentimiento_datos
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON DUPLICATE KEY UPDATE alias = VALUES(alias)`,
      [
        u.id_usuario, u.alias, u.fecha_ingreso, idUbicacion, u.rango_edad,
        idEspecie, idInteres, idPlataforma, u.es_artista, u.mensajes_30d,
        u.reacciones_30d, u.eventos_asistidos, u.comisiones_compradas,
        u.sentimiento_promedio, u.ultima_actividad, u.estatus, u.consentimiento_datos
      ]
    );
  }
  await conn.end();
  console.log(`[Etapa 8A] Carga en TiDB Cloud completada: ${usuariosLimpios.length} usuarios normalizados.`);

  // =========================================================================
  // ETAPA 8B: CARGA EN FIREBASE CLOUD FIRESTORE (NoSQL)
  // =========================================================================
  console.log('\n[Etapa 8B] Subiendo colecciones a Firebase Cloud Firestore...');
  await guardarEnLotesFirestore('interacciones', interaccionesValidas, 'id_interaccion');
  await guardarEnLotesFirestore('cuarentena_interacciones', interaccionesCuarentena, 'id_interaccion');

  const ejecucionId = `ETL_${new Date().toISOString().replace(/[-:T.Z]/g, '').slice(0, 14)}`;
  await dbFirestore.collection('bitacora_etl').doc(ejecucionId).set({
    ejecucion_id: ejecucionId,
    fecha_ejecucion: new Date().toISOString(),
    usuarios_procesados: {
      recibidos: usuariosRaw.length,
      aceptados: usuariosLimpios.length,
      anonimizados_privacidad: usuariosAnonimizados,
      duplicados_eliminados: dupUsuarios
    },
    interacciones_procesadas: {
      recibidos: interaccionesRaw.length,
      aceptados: interaccionesValidas.length,
      rechazados_cuarentena: interaccionesCuarentena.length,
      duplicados_eliminados: dupInteracciones
    }
  });

  console.log('[Etapa 8B] Carga en Firestore completada (interacciones, cuarentena_interacciones y bitacora_etl).');
  console.log('\n=== PROCESO ETL FINALIZADO CON ÉXITO ===');
}

ejecutarETL().catch((err) => {
  console.error('ERROR EN EL ETL:', err);
  process.exit(1);
});