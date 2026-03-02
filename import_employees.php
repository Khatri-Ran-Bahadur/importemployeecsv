<?php


declare(strict_types=1);

ini_set('memory_limit', '128M'); 
error_reporting(E_ALL);
set_time_limit(0);

const CONFLICT_LOG = __DIR__ . '/conflicts.log';

$dbHost = '127.0.0.1';
$dbName = 'import_employees';
$dbUser = 'root';
$dbPass = 'root';
$dbCharset = 'utf8mb4';

$table = 'employees';
$fields = ['name', 'phone', 'department']; 

if ($argc < 2) {
    fwrite(STDERR, "php import_employees.php /rnkhatri/Sites/interviewquestion/employees.csv\n");
    exit(1);
}

$csvPath = $argv[1];
if (!is_readable($csvPath)) {
    fwrite(STDERR, "CSV not readable: {$csvPath}");
    exit(1);
}

/**
 * Normalize values so comparisons are stable.
 * - trim whitespace
 * - convert empty string -> null
 * - optionally normalize phone formatting etc.
 */
function norm(?string $v): ?string {
    if ($v === null) return null;
    $v = trim($v);
    if ($v === '') return null;
    return $v;
}

/**
 * Write conflict log as 1 JSON line to keep it parseable.
 * Includes timestamps, email, old/new payloads.
 */
function logConflict(array $entry): void {
    $line = json_encode($entry, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
    if ($line === false) {
        // worst-case fallback; never crash import because logging failed
        $line = '{"error":"json_encode_failed"}';
    }
    file_put_contents(CONFLICT_LOG, $line . PHP_EOL, FILE_APPEND | LOCK_EX);
}

$inserted = 0;
$updated = 0;
$conflictsLogged = 0;
$skipped = 0;

$dsn = "mysql:host={$dbHost};dbname={$dbName};charset={$dbCharset}";

try {
    $pdo = new PDO($dsn, $dbUser, $dbPass, [
        PDO::ATTR_ERRMODE            => PDO::ERRMODE_EXCEPTION,
        PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
        PDO::ATTR_EMULATE_PREPARES   => false,
    ]);
} catch (Throwable $e) {
    fwrite(STDERR, "DB connection failed: " . $e->getMessage() . "\n");
    exit(1);
}

$pdo->beginTransaction();

// Prepared statements
// 1) Find by email
$sqlSelect = "SELECT email, " . implode(',', $fields) . " FROM {$table} WHERE email = ? LIMIT 1";
$stSelect = $pdo->prepare($sqlSelect);

// 2) Insert
$sqlInsert = "INSERT INTO {$table} (email, " . implode(',', $fields) . ")
            VALUES (?, " . implode(',', array_fill(0, count($fields), '?')) . ")";
$stInsert = $pdo->prepare($sqlInsert);

// 3) Update
$setParts = [];
foreach ($fields as $f) $setParts[] = "{$f} = ?";
$sqlUpdate = "UPDATE {$table} SET " . implode(', ', $setParts) . " WHERE email = ?";
$stUpdate = $pdo->prepare($sqlUpdate);

// Open CSV as stream
$fh = fopen($csvPath, 'rb');
if (!$fh) {
    fwrite(STDERR, "Unable to open CSV: {$csvPath}\n");
    exit(1);
}

// Read header
$header = fgetcsv($fh);
if ($header === false) {
    fwrite(STDERR, "CSV appears empty.\n");
    exit(1);
}

// Map header columns (case-insensitive)
$headerMap = [];
foreach ($header as $idx => $col) {
    $key = strtolower(trim((string)$col));
    if ($key !== '') $headerMap[$key] = $idx;
}

// Ensure at least email exists in header OR allow email first col fallback
$emailCol = $headerMap['email'] ?? null;

// Required columns check email must exist somehow
if ($emailCol === null) {
    $emailCol = 0;
}

$rowNum = 1;
$batchCount = 0;

try {
    while (($row = fgetcsv($fh)) !== false) {
        $rowNum++;

        // Skip totally empty rows
        $allEmpty = true;
        foreach ($row as $cell) {
            if (trim((string)$cell) !== '') { $allEmpty = false; break; }
        }
        if ($allEmpty) { $skipped++; continue; }

        $email = $row[$emailCol] ?? null;
        $email = norm($email);

        // Must have email
        if ($email === null || !filter_var($email, FILTER_VALIDATE_EMAIL)) {
            $skipped++;
            continue;
        }

        // Extract field values from CSV
        $incoming = ['email' => $email];
        foreach ($fields as $f) {
            $idx = $headerMap[$f] ?? null;
            $incoming[$f] = $idx !== null ? norm($row[$idx] ?? null) : null; // missing column => null
        }

        // Lookup existing by email
        $stSelect->execute([$email]);
        $existing = $stSelect->fetch();

        if (!$existing) {
            // INSERT
            $params = [$incoming['email']];
            foreach ($fields as $f) $params[] = $incoming[$f];
            $stInsert->execute($params);
            $inserted++;
        } else {
            // Compare
            $diff = [];
            foreach ($fields as $f) {
                $old = norm($existing[$f] ?? null);
                $new = $incoming[$f];
                // Consider null == "" after norm
                if ($old !== $new) {
                    $diff[$f] = ['old' => $old, 'new' => $new];
                }
            }

            if (empty($diff)) {
                // Exact duplicate -> skip silently
                $skipped++;
            } else {
                // Conflict -> log old vs new, then update
                logConflict([
                    'ts' => gmdate('c'),
                    'row' => $rowNum,
                    'email' => $email,
                    'diff' => $diff,
                    'old' => array_intersect_key($existing, array_flip(array_merge(['email'], $fields))),
                    'new' => $incoming,
                    'source_file' => basename($csvPath),
                ]);
                $conflictsLogged++;

                // UPDATE
                $params = [];
                foreach ($fields as $f) $params[] = $incoming[$f];
                $params[] = $email;
                $stUpdate->execute($params);
                $updated++;
            }
        }

        $batchCount++;

        if ($batchCount % 5000 === 0) {
            $pdo->commit();
            $pdo->beginTransaction();
        }
    }

    fclose($fh);

    $pdo->commit();
} catch (Throwable $e) {
    if ($pdo->inTransaction()) $pdo->rollBack();
    if (is_resource($fh)) fclose($fh);

    fwrite(STDERR, "Import failed at row {$rowNum}: " . $e->getMessage() . "\n");
    exit(1);
}

// Summary
echo "Inserted: {$inserted} | Updated: {$updated} | Conflicts Logged: {$conflictsLogged} | Skipped: {$skipped}\n";