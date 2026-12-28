<?php

namespace Tests\Unit;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Feature\Upserts;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

/**
 * What a filter registered with Database::addFilter() is told about the value it transforms: the attribute key and
 * the collection id, on encode as on decode, on single and bulk writes alike.
 */
final class FilterArgumentsTest extends TestCase
{
    private const string COLLECTION = 'secrets';

    private const string RECORDING = 'recordArguments';

    private const string LEGACY = 'legacyThreeArguments';

    private const string LEGACY_FOUR = 'legacyFourArguments';

    /**
     * The trailing arguments of every encode call, as [attribute, collection].
     *
     * @var list<array{string, string}>
     */
    private static array $encoded = [];

    /**
     * The trailing arguments of every decode call, as [attribute, collection].
     *
     * @var list<array{string, string}>
     */
    private static array $decoded = [];

    /**
     * The global filters registered before the test, restored after it.
     *
     * @var array<string, array{encode: callable, decode: callable, signature: string}>
     */
    private array $registered = [];

    private bool $defaultsRegistered = false;

    #[\Override]
    protected function setUp(): void
    {
        $this->registered = FilterRegistry::filters();
        $this->defaultsRegistered = FilterRegistry::defaultsRegistered();
    }

    #[\Override]
    protected function tearDown(): void
    {
        FilterRegistry::restore($this->registered, $this->defaultsRegistered);
    }

    /**
     * @return array<string, array{\Closure(): Adapter}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [static fn (): Adapter => new Memory()],
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:'))],
        ];
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testCreateEncodesWithTheAttributeAndCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());

        self::$encoded = [];
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));

        $this->assertEqualsCanonicalizing([['token', self::COLLECTION], ['code', self::COLLECTION]], self::$encoded);
        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('enc:secrets:token:a', $stored->getAttribute('token'));
        $this->assertSame('enc:secrets:code:b', $stored->getAttribute('code'));
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testDecodeReceivesTheCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));

        self::$decoded = [];
        $read = $database->getDocument(self::COLLECTION, 'one');

        $this->assertEqualsCanonicalizing([['token', self::COLLECTION], ['code', self::COLLECTION]], self::$decoded);
        $this->assertSame('a', $read->getAttribute('token'));
        $this->assertSame('b', $read->getAttribute('code'));
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testBulkUpdateEncodesWithTheAttributeAndCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'two', 'token' => 'c', 'code' => 'd']));

        self::$encoded = [];
        $updated = $database->updateDocuments(self::COLLECTION, new Document(['token' => 'z']));

        $this->assertSame(2, $updated);
        // The partial update is encoded first, then every attribute of the two matching rows, in no set order.
        $encoded = self::recorded();
        $this->assertNotEmpty($encoded);
        $this->assertSame(['token', self::COLLECTION], $encoded[0]);
        $this->assertEqualsCanonicalizing([
            ['token', self::COLLECTION],
            ['code', self::COLLECTION],
            ['token', self::COLLECTION],
            ['code', self::COLLECTION],
        ], \array_slice($encoded, 1));
        foreach (['one', 'two'] as $id) {
            $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, $id));
            $this->assertSame('enc:secrets:token:z', $stored->getAttribute('token'), "Row {$id} kept the old token");
        }
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testUpsertEncodesWithTheAttributeAndCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        if (! $database->getAdapter()->hasFeature(Upserts::class)) {
            $this->markTestSkipped('The adapter does not support upserts');
        }
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));

        self::$encoded = [];
        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'one', 'token' => 'x', 'code' => 'b', Document::PERMISSIONS => [Permission::read(Role::any())]]),
        ]);

        $this->assertContains(['token', self::COLLECTION], self::$encoded);
        $this->assertNotContains(['', ''], self::$encoded);
        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('enc:secrets:token:x', $stored->getAttribute('token'));
    }

    /**
     * Groups are decoded through a collection built for the aggregation; the filter is still told the collection each
     * group is read from, the joined one included.
     */
    public function testAggregateDecodesGroupsWithTheirCollection(): void
    {
        $database = $this->database(new SQLite(new PDO('sqlite::memory:')));
        $database->createCollection(Collection::create(
            id: 'vaults',
            attributes: [Attribute::string(key: 'label', size: 128, filters: [self::RECORDING])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));
        $database->createDocument('vaults', new Document([Document::ID => 'one', 'label' => 'L']));

        self::$decoded = [];
        $rows = $database->aggregate(self::COLLECTION, [
            Query::count('*', 'rows'),
            Query::join('vaults', 'v', [Query::on('$id', '$id')]),
            Query::groupBy(['token', 'v.label']),
        ]);

        $this->assertEqualsCanonicalizing([['token', self::COLLECTION], ['label', 'vaults']], self::$decoded);
        $this->assertCount(1, $rows);
        $this->assertSame('a', $rows[0]['token']);
        $this->assertSame('L', $rows[0]['v.label']);
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testThreeArgumentFilterStillEncodesAndDecodes(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b', 'note' => 'hello']));
        $database->updateDocuments(self::COLLECTION, new Document(['note' => 'bulk']));

        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('legacy:bulk', $stored->getAttribute('note'));
        $this->assertSame('bulk', $database->getDocument(self::COLLECTION, 'one')->getAttribute('note'));
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testFourArgumentFilterStillEncodesAndDecodes(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b', 'memo' => 'hello']));
        $database->updateDocuments(self::COLLECTION, new Document(['memo' => 'bulk']));

        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('memo:bulk', $stored->getAttribute('memo'));
        $this->assertSame('bulk', $database->getDocument(self::COLLECTION, 'one')->getAttribute('memo'));
    }

    /**
     * The encode calls recorded since the last reset.
     *
     * @return list<array{string, string}>
     */
    private static function recorded(): array
    {
        return self::$encoded;
    }

    private function database(Adapter $adapter): Database
    {
        Database::addFilter(
            self::RECORDING,
            static function (string $value, Document $document, Database $database, string $attribute = '', string $collection = ''): string {
                self::$encoded[] = [$attribute, $collection];

                return 'enc:'.$collection.':'.$attribute.':'.$value;
            },
            static function (?string $value, Document $document, Database $database, string $attribute = '', string $collection = ''): ?string {
                self::$decoded[] = [$attribute, $collection];
                $prefix = 'enc:'.$collection.':'.$attribute.':';
                if ($value === null) {
                    return null;
                }
                if (! \str_starts_with($value, $prefix)) {
                    return 'undecodable:'.$value;
                }

                return \substr($value, \strlen($prefix));
            },
        );

        // A filter written against the three-argument encode, with a fixed arity.
        Database::addFilter(
            self::LEGACY,
            static fn (string $value, Document $document, Database $database): string => 'legacy:'.$value,
            static fn (?string $value, Document $document, Database $database): ?string => $value === null ? null : \substr($value, \strlen('legacy:')),
        );

        // A filter written against the four-argument decode, with a fixed arity.
        Database::addFilter(
            self::LEGACY_FOUR,
            static fn (string $value, Document $document, Database $database, string $attribute): string => $attribute.':'.$value,
            static fn (?string $value, Document $document, Database $database, string $attribute): ?string => $value === null ? null : \substr($value, \strlen($attribute.':')),
        );

        $database = new Database($adapter, new Cache(new None()));
        $database->setDatabase('filters')->setNamespace('arguments_'.\uniqid());
        $database->create();
        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [
                Attribute::string(key: 'token', size: 128, filters: [self::RECORDING]),
                Attribute::string(key: 'code', size: 128, filters: [self::RECORDING]),
                Attribute::string(key: 'note', size: 128, required: false, filters: [self::LEGACY]),
                Attribute::string(key: 'memo', size: 128, required: false, filters: [self::LEGACY_FOUR]),
            ],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ));

        return $database;
    }
}
