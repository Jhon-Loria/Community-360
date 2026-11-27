require('dotenv').config();
const mysql = require('mysql2/promise');
const bcrypt = require('bcryptjs');

async function crearAdmin() {
  const conn = await mysql.createConnection({
    host: process.env.TIDB_HOST,
    port: Number(process.env.TIDB_PORT) || 4000,
    user: process.env.TIDB_USER,
    password: process.env.TIDB_PASSWORD,
    database: process.env.TIDB_DATABASE,
    ssl: { minVersion: 'TLSv1.2', rejectUnauthorized: true }
  });

  const nombre = 'Jhon Marco Loria Navarrete';
  const correo = 'admin@community360.com';
  const passwordPlana = 'Admin123!'; // Puedes cambiarla si gustas
  const rol = 'superadmin';

  // Generar hash seguro con bcryptjs
  const salt = await bcrypt.genSalt(10);
  const passwordHash = await bcrypt.hash(passwordPlana, salt);

  await conn.execute(
    `INSERT INTO administradores (nombre_completo, correo, password_hash, rol)
     VALUES (?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE password_hash = VALUES(password_hash)`,
    [nombre, correo, passwordHash, rol]
  );

  console.log('✅ Administrador registrado con éxito en TiDB Cloud');
  console.log(`Correo: ${correo}`);
  console.log(`Hash guardado: ${passwordHash}`);

  await conn.end();
}

crearAdmin().catch((err) => {
  console.error('❌ Error al crear administrador:', err);
  process.exit(1);
});