import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Gives engines their metadata tags once SEMOSS has registered them (SEMOSS_ENGINE_TAGS).
 *
 * seed_engine_tags.py wrote the wanted tags as TYPE, NAME, TAG lines. SEMOSS creates an
 * engine's catalog row itself, shortly after it starts, so this runs in the background
 * and polls until each engine is there. It never delays or fails SEMOSS: every problem
 * is printed and the process simply ends.
 *
 * Rules:
 *   - an engine is tagged only if it has no "tag" metadata at all, so a tag an
 *     administrator changed or removed is not put back on the next start;
 *   - the check and the inserts are one transaction under an advisory lock, so several
 *     containers starting together add each tag once;
 *   - a name that matches more than one engine of the type is skipped, never guessed.
 *
 * The connection settings are the system "security" database's own, the same
 * CUSTOM_SECURITY_CONNECTION_URL / _USERNAME / _PASSWORD SEMOSS reads, taken from the
 * environment and never printed. The image's providers and trust store apply, so
 * sslmode=verify-full checks the RDS chain and host name.
 *
 * Usage: java ... EngineTagSeed TAGS_FILE
 * SEMOSS_ENGINE_TAGS_WAIT_SECONDS bounds the wait (default 900).
 */
public final class EngineTagSeed {
    private static final long LOCK_KEY = 727275L;
    private static final long POLL_MILLIS = 10_000L;

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("engine tags: usage: EngineTagSeed TAGS_FILE");
            System.exit(2);
        }
        Map<String, List<String>> wanted = read(Path.of(args[0]));
        if (wanted.isEmpty()) {
            return;
        }
        String url = required("CUSTOM_SECURITY_CONNECTION_URL");
        Properties properties = new Properties();
        properties.setProperty("user", required("CUSTOM_SECURITY_USERNAME"));
        properties.setProperty("password", required("CUSTOM_SECURITY_PASSWORD"));
        properties.setProperty("connectTimeout", "10");
        properties.setProperty("socketTimeout", "30");
        Class.forName("org.postgresql.Driver");

        long waitSeconds = 900;
        String configured = System.getenv("SEMOSS_ENGINE_TAGS_WAIT_SECONDS");
        if (configured != null && configured.matches("[0-9]{1,5}")) {
            waitSeconds = Long.parseLong(configured);
        }
        long deadline = System.currentTimeMillis() + waitSeconds * 1000L;
        Map<String, List<String>> pending = new LinkedHashMap<>(wanted);
        String lastError = null;
        while (!pending.isEmpty() && System.currentTimeMillis() < deadline) {
            try (Connection connection = DriverManager.getConnection(url, properties)) {
                connection.setAutoCommit(false);
                for (String key : new ArrayList<>(pending.keySet())) {
                    if (apply(connection, key, pending.get(key))) {
                        pending.remove(key);
                    }
                }
                lastError = null;
            } catch (Exception error) {
                // the catalog tables may not exist yet on a first start; try again
                lastError = error.getClass().getSimpleName() + ": " + error.getMessage();
            }
            if (!pending.isEmpty()) {
                Thread.sleep(POLL_MILLIS);
            }
        }
        if (pending.isEmpty()) {
            System.out.println("PASS: engine tags applied");
        } else {
            System.err.println("engine tags: gave up waiting for " + pending.size() + " engine(s): "
                    + String.join("; ", pending.keySet().stream().map(k -> k.replace('\t', '/')).toList())
                    + (lastError == null ? "" : " (last error: " + lastError + ")"));
        }
    }

    /** True when this engine is finished with: tagged, already tagged by someone, or not to be guessed. */
    private static boolean apply(Connection connection, String key, List<String> tags) throws Exception {
        String[] parts = key.split("\t", 2);
        String type = parts[0];
        String name = parts[1];
        try {
            try (var lock = connection.createStatement()) {
                lock.execute("SELECT pg_advisory_xact_lock(" + LOCK_KEY + ")");
            }
            List<String> ids = new ArrayList<>();
            try (PreparedStatement find = connection
                    .prepareStatement("SELECT engineid FROM engine WHERE enginename = ? AND enginetype = ?")) {
                find.setString(1, name);
                find.setString(2, type);
                try (ResultSet result = find.executeQuery()) {
                    while (result.next()) {
                        ids.add(result.getString(1));
                    }
                }
            }
            if (ids.isEmpty()) {
                connection.rollback();
                return false;
            }
            if (ids.size() > 1) {
                System.err.println("engine tags: " + type + " " + name + " matches " + ids.size()
                        + " engines; not tagging it");
                connection.rollback();
                return true;
            }
            String id = ids.get(0);
            boolean tagged;
            try (PreparedStatement check = connection
                    .prepareStatement("SELECT 1 FROM enginemeta WHERE engineid = ? AND metakey = 'tag'")) {
                check.setString(1, id);
                try (ResultSet result = check.executeQuery()) {
                    tagged = result.next();
                }
            }
            if (!tagged) {
                try (PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO enginemeta (engineid, metakey, metavalue, metaorder) VALUES (?, 'tag', ?, ?)")) {
                    for (int order = 0; order < tags.size(); order++) {
                        insert.setString(1, id);
                        insert.setString(2, tags.get(order));
                        insert.setInt(3, order);
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }
                System.out.println("engine tags: " + type + " " + name + " tagged " + tags);
            }
            connection.commit();
            return true;
        } catch (Exception error) {
            connection.rollback();
            throw error;
        }
    }

    private static Map<String, List<String>> read(Path file) throws Exception {
        Map<String, List<String>> wanted = new LinkedHashMap<>();
        for (String line : Files.readAllLines(file)) {
            String[] parts = line.split("\t");
            if (parts.length != 3) {
                continue;
            }
            wanted.computeIfAbsent(parts[0] + "\t" + parts[1], k -> new ArrayList<>()).add(parts[2]);
        }
        return wanted;
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            System.err.println("engine tags: " + name + " is not set; no engine will be tagged");
            System.exit(1);
        }
        return value;
    }
}
