<?php

namespace Tests\Unit\Indexes;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

final class FulltextShrinkRollbackTest extends TestCase
{
    private const string COLLECTION = 'articles';

    private const string REFUSED = 'tag_body';

    /**
     * @return array<string, array{bool}>
     */
    public static function tenancies(): array
    {
        return [
            'sqlite' => [false],
            'sqlite shared tables' => [true],
        ];
    }

    #[DataProvider('tenancies')]
    public function testAFailedShrinkKeepsTheFulltextIndexesItRebuiltBeforeTheFailure(bool $shared): void
    {
        $pdo = new PDO('sqlite::memory:');
        $failure = new RuntimeException('the engine refuses the rebuilt index');
        $database = $this->database($this->refusingRebuild($pdo, $failure), $shared);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'notes', 'title' => 'Notes', 'body' => 'Analytical engine', 'summary' => 'Engines', 'tag' => 'history']));
        $tables = $this->fulltextTables($pdo);
        $indexes = $this->indexDefinitions($database);

        try {
            $database->deleteAttribute(self::COLLECTION, 'body');
            $this->fail('a shrink the engine refuses must fail the delete');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'the original error surfaces, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertSame($tables, $this->fulltextTables($pdo), 'every FTS5 table is back as it was');
        $this->assertSame($indexes, $this->indexDefinitions($database), 'every index is back as it was, in its place');
        $this->assertContains('body', \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection(self::COLLECTION)->attributes()));
    }

    private function refusingRebuild(PDO $pdo, RuntimeException $failure): SQLite
    {
        return new class ($pdo, self::REFUSED, $failure) extends SQLite {
            public function __construct(PDO $pdo, private readonly string $refused, private readonly RuntimeException $failure)
            {
                parent::__construct($pdo);
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = [], Event $event = Event::IndexCreate): bool
            {
                if ($index->key === $this->refused && ! \in_array('body', $index->attributes, true)) {
                    throw $this->failure;
                }

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation, $event);
            }
        };
    }

    /**
     * @return list<string>
     */
    private function fulltextTables(PDO $pdo): array
    {
        $statement = $pdo->query("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE '%fts%' ORDER BY name");
        $this->assertNotFalse($statement);
        $tables = $statement->fetchAll(PDO::FETCH_COLUMN);

        return \array_values(\array_map(static fn (mixed $table): string => \is_string($table) ? $table : '', $tables));
    }

    /**
     * @return list<array<string, mixed>>
     */
    private function indexDefinitions(Database $database): array
    {
        return \array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $database->getCollection(self::COLLECTION)->indexes());
    }

    private function database(SQLite $adapter, bool $shared): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization($authorization)
            ->setDatabase('fulltext_shrink')
            ->setNamespace('fulltext_shrink_'.\uniqid());
        if ($shared) {
            $database->setSharedTables(true)->setTenant(1);
        }
        $database->create();

        $database->createCollection(Collection::create(id: self::COLLECTION, attributes: [
            Attribute::string(key: 'title', size: 64),
            Attribute::string(key: 'body', size: 64),
            Attribute::string(key: 'summary', size: 64),
            Attribute::string(key: 'tag', size: 64),
        ], indexes: [
            Index::fulltext(key: 'title_body', attributes: ['title', 'body']),
            Index::fulltext(key: 'by_summary', attributes: ['summary']),
            Index::key(key: self::REFUSED, attributes: ['tag', 'body']),
        ], permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())], documentSecurity: false));

        return $database;
    }
}
