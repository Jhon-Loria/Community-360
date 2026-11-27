require('dotenv').config();
process.env.NODE_TLS_REJECT_UNAUTHORIZED = '0';

const mysql = require('mysql2/promise');
const bcrypt = require('bcryptjs');

async function crearDocente() {
  const connection = await mysql.createConnection({
    host: process.env.TIDB_HOST,
    port: Number(process.env.TIDB_PORT) || 4000,
    user: process.env.TIDB_USER,
    password: process.env.TIDB_PASSWORD,
    database: process.env.TIDB_DATABASE,
    ssl: { minVersion: 'TLSv1.2', rejectUnauthorized: false }
  });

  try {
    const nombreCompleto = 'Lizandro Reyes';
    const correo = 'lizandro.reyes@utmetropolitana.edu.mx';
    const passwordPlana = 'lizandr0_reye$';
    const rol = 'admin';

    const passwordHash = await bcrypt.hash(passwordPlana, 10);

    // Inserta al docente (o actualiza su contraseña si el correo ya existía)
    await connection.execute(
      `INSERT INTO administradores (nombre_completo, correo, password_hash, rol)
       VALUES (?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE password_hash = VALUES(password_hash), nombre_completo = VALUES(nombre_completo)`,
      [nombreCompleto, correo, passwordHash, rol]
    );

    console.log('✅ Usuario docente creado y activo en TiDB Cloud.');
    console.log(`   Correo: ${correo}`);
    console.log(`   Contraseña: ${passwordPlana}`);
  } catch (error) {
    console.error('❌ Error al crear el usuario docente:', error);
  } finally {
    await connection.end();
  }
}

crearDocente();