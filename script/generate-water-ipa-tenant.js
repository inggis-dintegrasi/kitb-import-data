import { v7 as uuid } from 'uuid';
import neo4j from 'neo4j-driver';
import fs from 'fs';
import csv from 'csv-parser';
import dotenv from 'dotenv';

dotenv.config({ path: '../.env' });

const {
  NEO4J_HOST,
  NEO4J_USER: NEO4J_USERNAME,
  NEO4J_PASSWORD,
  NEO4J_DATABASE,
} = process.env;

console.log(`Using Neo4j database: ${NEO4J_DATABASE} on host: ${NEO4J_HOST}`);

const REQUIRED_COLUMNS = ['tenantName', 'date', 'time', 'value'];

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

  // ---------- Validation helpers ----------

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
    if (cleaned === '') return null;

    const num = Number(cleaned);
    if (Number.isNaN(num)) {
      return { __error: `Invalid numeric value "${value}"` };
    }

    return num;
  }

  convertDateToEpoch(dateStr) {
    if (!dateStr) return { __error: 'Date is empty' };

    const trimmed = String(dateStr).trim();

    // Basic format check: YYYY-MM-DD
    if (!/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) {
      return {
        __error: `Invalid date format "${dateStr}" (expected YYYY-MM-DD)`,
      };
    }

    const date = new Date(`${trimmed}T00:00:00Z`);
    const time = date.getTime();

    if (Number.isNaN(time)) {
      return { __error: `Invalid date value "${dateStr}"` };
    }

    return Math.floor(time / 1000);
  }

  validateTime(value) {
    if (value === null || value === undefined || value === '') return null;

    const timeStr = String(value).trim();

    // Very simple HH:MM or HH:MM:SS check
    if (!/^\d{2}:\d{2}(:\d{2})?$/.test(timeStr)) {
      return {
        __error: `Invalid time format "${value}" (expected HH:MM or HH:MM:SS)`,
      };
    }

    return timeStr;
  }

  static extractValidationResult(result, errors) {
    if (result && typeof result === 'object' && result.__error) {
      errors.push(result.__error);
      return null;
    }
    return result;
  }

  // ---------- CSV reading ----------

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

  // ---------- Import logic ----------

  async importWaterIpaTenant(csvPath) {
    console.log(`\n🚰 Importing Water IPA Tenant from ${csvPath}`);

    const data = await this.readCSV(csvPath);

    if (data.length === 0) {
      console.log('⚠️ CSV is empty, nothing to import');
      return;
    }

    // Check required columns
    const headerRow = data[0];
    const missingCols = REQUIRED_COLUMNS.filter((col) => !(col in headerRow));
    if (missingCols.length) {
      throw new Error(`Missing required columns: ${missingCols.join(', ')}`);
    }

    const validationErrors = [];
    const cleanedRows = [];

    data.forEach((row, index) => {
      const rowNumber = index + 1;
      const errors = [];

      // tenantName
      const tenantName =
        row.tenantName != null ? String(row.tenantName).trim() : '';
      if (!tenantName) {
        errors.push('tenantName is empty');
      }

      // date
      const epochDate = WaterIpaTenantImporter.extractValidationResult(
        this.convertDateToEpoch(row.date),
        errors,
      );

      // time
      const time = WaterIpaTenantImporter.extractValidationResult(
        this.validateTime(row.time),
        errors,
      );

      // value
      const value = WaterIpaTenantImporter.extractValidationResult(
        this.cleanNumericValue(row.value),
        errors,
      );

      if (errors.length > 0) {
        validationErrors.push({ rowNumber, errors, row });
        return;
      }

      cleanedRows.push({
        id: uuid(),
        tenantName,
        date: epochDate,
        time,
        value,
      });
    });

    console.log(`Total rows in CSV: ${data.length}`);

    if (validationErrors.length > 0) {
      console.error(
        '\n❌ Validation failed. Aborting import. No data has been written to Neo4j.',
      );
      console.error(`Total invalid rows: ${validationErrors.length}`);

      // Show first few errors for debugging
      validationErrors.slice(0, 10).forEach((err) => {
        console.error(
          `Row #${err.rowNumber} errors: ${err.errors.join(' | ')}\n  Data:`,
          err.row,
        );
      });

      if (validationErrors.length > 10) {
        console.error(
          `...and ${validationErrors.length - 10} more invalid rows.`,
        );
      }

      throw new Error('Validation failed. Import aborted.');
    }

    console.log(
      `All ${cleanedRows.length} rows passed validation. Proceeding to Neo4j...`,
    );

    const session = this.driver.session({ database: this.database });

    const toNumber = (v) => (neo4j.isInt(v) ? v.toNumber() : v);

    try {
      // Run pre-check and write in a single write transaction
      const writeResult = await session.executeWrite(async (tx) => {
        // 1) Pre-check: ensure no duplicate date WaterIpaTenant exist
        const checkDateQuery = `
            UNWIND $rows AS row
            MATCH (t:WaterIpaTenant {date: row.date})
            WHERE coalesce(toInteger(t.deletedAt), 0) = 0
            RETURN COLLECT(DISTINCT t.date) AS dates
          `;

        const checkDateCheckResult = await tx.run(checkDateQuery, {
          rows: cleanedRows,
        });
        const existingDatesRecord = checkDateCheckResult.records[0];
        const existingDates = existingDatesRecord.get('dates');

        if (existingDates.length > 0) {
          throw new Error('Some days already exist in record. Import aborted.');
        }

        // 2) Pre-check: ensure all UnitTenant exist
        const checkQuery = `
          UNWIND $rows AS row
          OPTIONAL MATCH (t:UnitTenant)
          WHERE toLower(t.name) = toLower(row.tenantName)
            AND coalesce(toInteger(t.deletedAt), 0) = 0
          RETURN
            count(row) AS totalRows,
            count(t)   AS matchedRows,
            collect(
              CASE WHEN t IS NULL THEN row.tenantName END
            ) AS missingTenants
        `;

        const checkResult = await tx.run(checkQuery, { rows: cleanedRows });
        const checkRecord = checkResult.records[0];

        const totalRows = toNumber(checkRecord.get('totalRows'));
        const matchedRows = toNumber(checkRecord.get('matchedRows'));
        const missingTenantsRaw = checkRecord.get('missingTenants') || [];
        const missingTenants = [
          ...new Set(
            missingTenantsRaw.filter((x) => x !== null && x !== undefined),
          ),
        ];

        if (matchedRows !== totalRows) {
          console.error(
            '\n❌ UnitTenant existence check failed. Aborting import.',
          );
          console.error(`Total rows: ${totalRows}`);
          console.error(`Matched UnitTenant: ${matchedRows}`);
          console.error(
            `Missing UnitTenant for ${totalRows - matchedRows} row(s).`,
          );

          if (missingTenants.length > 0) {
            console.error('\nMissing tenantName(s):');
            missingTenants.forEach((name) => console.error(`  - ${name}`));
          }

          throw new Error(
            'UnitTenant not found for some rows. Import aborted.',
          );
        }

        console.log(
          `✓ All ${totalRows} tenantName(s) exist in UnitTenant. Proceeding to batch write...`,
        );

        // 2) Actual batch write
        const writeQuery = `
          UNWIND $rows AS row
          MATCH (t:UnitTenant)
          WHERE toLower(t.name) = toLower(row.tenantName)
            AND coalesce(toInteger(t.deletedAt), 0) = 0
          
          MERGE (t)-[:HAS_WATER_IPA_TENANT]->(w:WaterIpaTenant {id: row.id})
          ON CREATE SET
            w.date      = row.date,
            w.time      = row.time,
            w.value     = row.value,
            w.createdAt = toInteger(timestamp() / 1000),
            w.updatedAt = toInteger(timestamp() / 1000)
          ON MATCH SET
            w.time      = row.time,
            w.value     = row.value,
            w.updatedAt = toInteger(timestamp() / 1000)
          
          RETURN count(*) AS written
        `;

        return tx.run(writeQuery, { rows: cleanedRows });
      });

      if (!writeResult.records.length) {
        console.warn('⚠️ No records returned from batch write');
        return;
      }

      const written = toNumber(writeResult.records[0].get('written'));

      console.log('\n===== BATCH WRITE RESULT =====');
      console.log(`Rows written: ${written}`);
      console.log('\n✓ Batch import finished (transaction committed)');
    } finally {
      await session.close();
    }
  }
}

// ==========================
// MAIN
// ==========================
async function main() {
  const CSV_PATH = '../csv/30 Nov 2025.csv';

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

main().catch((err) => {
  console.error('Unhandled error:', err);
});
