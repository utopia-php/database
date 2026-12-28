<?php

namespace Tests\E2E\Adapter\SharedTables;

use PDO as PhpPDO;
use Redis;
use Tests\E2E\Adapter\Base;
use Tests\E2E\Adapter\Scopes\MySQLJoinPlanTests;
use Utopia\Cache\Adapter\None as NoCache;
use Utopia\Cache\Adapter\Redis as RedisAdapter;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\MySQL;
use Utopia\Database\Database;
use Utopia\Database\Hook\Permissions;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\PDO;

class MySQLTest extends Base
{
    use MySQLJoinPlanTests;

    public static ?Database $database = null;

    protected static ?PDO $pdo = null;

    #[\Override]
    protected static string $namespace;

    // Remove once all methods are implemented
    /**
     * Return name of adapter
     */
    public static function getAdapterName(): string
    {
        return 'mysql';
    }

    #[\Override]
    public function getDatabase(): Database
    {
        if (! is_null(self::$database)) {
            return self::$database;
        }

        $dbHost = 'mysql';
        $dbPort = '3307';
        $dbUser = 'root';
        $dbPass = 'password';

        $pdo = new PDO("mysql:host={$dbHost};port={$dbPort};charset=utf8mb4", $dbUser, $dbPass, self::PDO_ATTRIBUTES);

        $redis = new Redis();
        $redis->connect('redis', 6379);
        $redis->select(8);

        $cache = new Cache((new RedisAdapter($redis))->setMaxRetries(3));

        $database = new Database(new MySQL($pdo), $cache);
        assert(self::$authorization !== null);
        $database
            ->setAuthorization(self::$authorization)
            ->setDatabase($this->testDatabase)
            ->setSharedTables(true)
            ->setTenant(999)
            ->setNamespace(static::$namespace = 'st_'.static::getTestToken())
            ->setLocks(true);

        if ($database->exists()) {
            $database->delete();
        }

        $database->create();

        self::$pdo = $pdo;

        return self::$database = $database;
    }

    #[\Override]
    protected function secondConnection(): ?Database
    {
        $pdo = new PDO(
            'mysql:host=mysql;port=3307;charset=utf8mb4',
            'root',
            'password',
            [PhpPDO::ATTR_PERSISTENT => false] + self::PDO_ATTRIBUTES,
        );

        $main = $this->getDatabase();
        $database = new Database(new MySQL($pdo), new Cache(new NoCache()));
        assert(self::$authorization !== null);

        return $database
            ->setAuthorization(self::$authorization)
            ->setDatabase($main->getDatabase())
            ->setSharedTables(true)
            ->setTenant($main->getTenant())
            ->setNamespace($main->getNamespace())
            ->addHook(new Permissions())
            ->addHook(new Relationships());
    }

    #[\Override]
    protected function deleteColumn(string $collection, string $column): bool
    {
        $sqlTable = '`'.$this->getDatabase()->getDatabase().'`.`'.$this->getDatabase()->getNamespace().'_'.$collection.'`';
        $sql = "ALTER TABLE {$sqlTable} DROP COLUMN `{$column}`";

        assert(self::$pdo !== null);
        self::$pdo->exec($sql);

        return true;
    }

    #[\Override]
    protected function deleteIndex(string $collection, string $index): bool
    {
        $sqlTable = '`'.$this->getDatabase()->getDatabase().'`.`'.$this->getDatabase()->getNamespace().'_'.$collection.'`';
        $sql = "DROP INDEX `{$index}` ON {$sqlTable}";

        assert(self::$pdo !== null);
        self::$pdo->exec($sql);

        return true;
    }
}
