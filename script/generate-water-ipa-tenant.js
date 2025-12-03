const neo4j = require('neo4j-driver');
const fs = require('fs');
const csv = require('csv-parser');
require('dotenv').config({ path: '../.env' });

const NEO4J_HOST = process.env.NEO4J_HOST;
const NEO4J_USERNAME = process.env.NEO4J_USER;
const NEO4J_PASSWORD = process.env.NEO4J_PASSWORD;
const NEO4J_DATABASE = process.env.NEO4J_DATABASE;

console.log(NEO4J_USERNAME, NEO4J_PASSWORD, NEO4J_DATABASE);
class WaterIpaTenantImporter {
  constructor(host, database, username, password) {
    this.driver = neo4j.driver(host, neo4j.auth.basic(username, password));
    this.database = database;
    console.log('✓ Connected to Neo4j database');
  }

  async close() {
    await this.driver.close();
    console.log('✓ Closed Neo4j connection');
  }

  cleanNumericValue(value) {
    if (
      value === null ||
      value === undefined ||
      value === '' ||
      value === '-'
    ) {
      return null;
    }

    const cleaned = String(value).replace(/,/g, '').trim();
    return cleaned === '' ? null : Number(cleaned);
  }

  convertDateToEpoch(dateStr) {
    const date = new Date(`${dateStr}T00:00:00Z`);
    return Math.floor(date.getTime() / 1000);
  }

  async readCSV(csvPath) {
    return new Promise((resolve, reject) => {
      const results = [];

      if (!fs.existsSync(csvPath)) {
        reject(new Error(`File not found: ${csvPath}`));
        return;
      }

      fs.createReadStream(csvPath)
        .pipe(csv())
        .on('data', (data) => results.push(data))
        .on('end', () => resolve(results))
        .on('error', reject);
    });
  }

  async importWaterIpaTenant(csvPath) {
    console.log(`\n🚰 Importing Water IPA Tenant from ${csvPath}`);

    const data = await this.readCSV(csvPath);

    const requiredCols = ['tenantName', 'date', 'time', 'value'];
    if (data.length > 0) {
      const missing = requiredCols.filter((col) => !(col in data[0]));
      if (missing.length) {
        throw new Error(`Missing required columns: ${missing.join(', ')}`);
      }
    }

    const session = this.driver.session({
      database: this.database,
    });

    let success = 0;
    let skipped = 0;

    try {
      for (const row of data) {
        const tenantName = row.tenantName?.trim();
        const epochDate = this.convertDateToEpoch(row.date);
        const time = row.time?.trim() || null;
        const value = this.cleanNumericValue(row.value);

        if (!tenantName || !epochDate) {
          console.warn('⚠️ Invalid row skipped:', row);
          skipped++;
          continue;
        }

        const result = await session.run(
          `
          MATCH (t:UnitTenant)
          WHERE toLower(t.name) = toLower($tenantName)
            AND coalesce(toInteger(t.deletedAt), 0) = 0

          MERGE (t)-[:HAS_WATER_IPA_TENANT]->(w:WaterIpaTenant {date: $date})
          ON CREATE SET
            w.id        = randomUUID(),
            w.time      = $time,
            w.value     = $value,
            w.createdAt = toInteger(timestamp() / 1000),
            w.updatedAt = toInteger(timestamp() / 1000)
          ON MATCH SET
            w.time      = $time,
            w.value     = $value,
            w.updatedAt = toInteger(timestamp() / 1000)

          RETURN t.id AS tenantId
          `,
          {
            tenantName,
            date: epochDate,
            time,
            value,
          },
        );

        if (result.records.length === 0) {
          console.warn(`⚠️ UnitTenant not found: ${tenantName}`);
          skipped++;
        } else {
          success++;
        }
      }

      console.log(`✓ Imported: ${success}`);
      console.log(`⚠️ Skipped: ${skipped}`);
    } finally {
      await session.close();
    }
  }
}

// ==========================
// MAIN
// ==========================
async function main() {
  const CSV_PATH = '../csv/water_ipa_tenant.csv';

  const importer = new WaterIpaTenantImporter(
    NEO4J_HOST,
    NEO4J_DATABASE,
    NEO4J_USERNAME,
    NEO4J_PASSWORD,
  );

  try {
    await importer.importWaterIpaTenant(CSV_PATH);
    console.log('\n✅ Import completed successfully');
  } catch (err) {
    console.error('❌ Import error:', err.message);
  } finally {
    await importer.close();
  }
}

main().catch(console.error);
