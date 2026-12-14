<?php

namespace Tests\Unit;

use PHPUnit\Framework\TestCase;
use Tests\Unit\Adapter\FeatureAdapterStub;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Filter\Callback;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\PermissionType;
use Utopia\Database\Query;
use Utopia\Query\Schema\ColumnType;

class CacheKeyTest extends TestCase
{
    /**
     * @param  list<Callback>  $filters
     */
    private function createDatabase(array $filters = [], string $database = 'test'): Database
    {
        $adapter = self::createStub(Adapter::class);
        $adapter->method('supports')->willReturn(false);
        $adapter->method('getTenant')->willReturn(null);
        $adapter->method('getNamespace')->willReturn('test');
        $adapter->method('getDatabase')->willReturn($database);

        return new Database($adapter, new Cache(new None()), $filters);
    }

    private function getHashKey(Database $db, string $collection = 'col', string $docId = 'doc1'): string
    {
        [, , $hashKey] = $db->getCacheKeys($collection, $docId);
        return $hashKey;
    }

    public function testBaseKeysMatchScopedVariantKeys(): void
    {
        $adapter = self::createStub(FeatureAdapterStub::class);
        $adapter->method('hasFeature')->willReturnCallback(
            fn (string $feature): bool => $feature === Feature\Connection::class
        );
        $adapter->method('hostname')->willReturn('mysql-project');
        $adapter->method('getNamespace')->willReturn('project');
        $adapter->method('getTenant')->willReturn(42);
        $adapter->method('hasSharedTables')->willReturn(true);

        $db = new Database($adapter, new Cache(new None()));
        $db->setGlobalCollections(['global']);

        foreach ([['col', 'doc'], [Database::METADATA, 'col'], [Database::METADATA, 'global']] as [$collection, $document]) {
            $full = $db->getCacheKeys($collection, $document, ['name']);
            $withoutHash = $db->getCacheBaseKeys($collection, $document);

            $this->assertSame([$full[0], $full[1]], $withoutHash);
            $this->assertNotSame('', $full[2]);
        }
    }

    public function testCacheKeysSeparateDatabasesSharingANamespace(): void
    {
        $console = $this->createDatabase(database: 'console');
        $project = $this->createDatabase(database: 'project');

        $this->assertNotSame(
            $console->getCacheKeys('users', 'user1'),
            $project->getCacheKeys('users', 'user1'),
        );
        $this->assertNotSame(
            $console->getQueryCacheKey('users'),
            $project->getQueryCacheKey('users'),
        );
    }

    public function testSameConfigProducesSameCacheKey(): void
    {
        $db1 = $this->createDatabase();
        $db2 = $this->createDatabase();

        $this->assertEquals($this->getHashKey($db1), $this->getHashKey($db2));
    }

    public function testDifferentSelectsProduceDifferentCacheKeys(): void
    {
        $db = $this->createDatabase();

        [, , $hashA] = $db->getCacheKeys('col', 'doc1', ['name']);
        [, , $hashB] = $db->getCacheKeys('col', 'doc1', ['email']);

        $this->assertNotEquals($hashA, $hashB);
    }

    public function testSelectOrderDoesNotAffectCacheKey(): void
    {
        $db = $this->createDatabase();

        [, , $hashA] = $db->getCacheKeys('col', 'doc1', ['name', 'email']);
        [, , $hashB] = $db->getCacheKeys('col', 'doc1', ['email', 'name']);

        $this->assertEquals($hashA, $hashB);
    }

    public function testConstructorFilterProducesDifferentCacheKey(): void
    {
        $noop = static fn (mixed $value): mixed => $value;

        $this->assertNotSame(
            $this->getHashKey($this->createDatabase()),
            $this->getHashKey($this->createDatabase([new Callback('myFilter', $noop, $noop)])),
        );
    }

    public function testDifferentConstructorFilterClosuresProduceDifferentCacheKeys(): void
    {
        $noopA = static fn (mixed $value): mixed => $value;
        $noopB = static fn (mixed $value): mixed => $value;

        $this->assertNotSame(
            $this->getHashKey($this->createDatabase([new Callback('myFilter', $noopA, $noopA)])),
            $this->getHashKey($this->createDatabase([new Callback('myFilter', $noopB, $noopB)])),
        );
    }

    public function testSameConstructorFilterClosuresShareCacheKeys(): void
    {
        $noop = static fn (mixed $value): mixed => $value;

        $this->assertSame(
            $this->getHashKey($this->createDatabase([new Callback('myFilter', $noop, $noop)])),
            $this->getHashKey($this->createDatabase([new Callback('myFilter', $noop, $noop)])),
        );
    }

    public function testDisabledFiltersProduceDifferentCacheKey(): void
    {
        $db = $this->createDatabase();

        $hashEnabled = $this->getHashKey($db);

        $hashDisabled = $db->skipFilters(function () use ($db) {
            return $this->getHashKey($db);
        }, ['json']);

        $this->assertNotEquals($hashEnabled, $hashDisabled);
    }

    public function testFiltersDisabledEntirelyProducesDifferentCacheKey(): void
    {
        $db = $this->createDatabase();

        $hashEnabled = $this->getHashKey($db);

        $db->setFiltering(false);
        $hashDisabled = $this->getHashKey($db);
        $db->setFiltering(true);

        $this->assertNotEquals($hashEnabled, $hashDisabled);
    }

    /**
     * The digest other readers of the cache (such as the Rust port) rebuild: md5 of the JSON of the sorted
     * selects, the relationships flag and the active filter signatures sorted by name.
     *
     * @param  list<string>  $selects
     * @param  array<string, bool>  $exclusions
     */
    private function expectedHashKey(Database $db, array $selects, array $exclusions = []): string
    {
        $signatures = [];
        foreach (FilterRegistry::filters() as $name => $callbacks) {
            $signatures[$name] = $callbacks['signature'];
        }
        $signatures = \array_diff_key($db->getFilters()->signatures() + $signatures, $exclusions);
        \ksort($signatures);
        \sort($selects);

        [, $documentKey] = $db->getCacheBaseKeys('col', 'doc1');

        return $documentKey.':'.\md5(\json_encode([
            'selects' => $selects,
            'relationships' => false,
            'filters' => $signatures,
        ]) ?: '');
    }

    public function testRepeatedHashKeysMatchTheirDigest(): void
    {
        $db = $this->createDatabase();

        foreach ([[], ['name'], ['email', 'name'], []] as $selects) {
            for ($i = 0; $i < 2; $i++) {
                [, , $hashKey] = $db->getCacheKeys('col', 'doc1', $selects);
                $this->assertSame($this->expectedHashKey($db, $selects), $hashKey);
            }
        }
    }

    public function testFilterAddedAfterAKeyWasBuiltChangesTheKey(): void
    {
        $db = $this->createDatabase();
        $before = $this->getHashKey($db);
        $filters = FilterRegistry::filters();
        $defaultsRegistered = FilterRegistry::defaultsRegistered();

        try {
            Database::addFilter('cacheKeyLateFilter', static fn (mixed $value): mixed => $value, static fn (mixed $value): mixed => $value);

            $after = $this->getHashKey($db);
            $this->assertNotSame($before, $after);
            $this->assertSame($this->expectedHashKey($db, []), $after);
        } finally {
            FilterRegistry::restore($filters, $defaultsRegistered);
        }

        $this->assertSame($before, $this->getHashKey($db));
    }

    public function testCodecRegisteredOnASharedRegistryAfterAKeyWasBuiltChangesTheKey(): void
    {
        $db = $this->createDatabase();
        $other = $this->createDatabase()->setFilters($db->getFilters());
        $before = $this->getHashKey($db);

        $noop = static fn (mixed $value): mixed => $value;
        $other->getFilters()->register(new Callback('sharedLateCodec', $noop, $noop));

        $after = $this->getHashKey($db);
        $this->assertNotSame($before, $after);
        $this->assertSame($this->expectedHashKey($db, []), $after);
        $this->assertSame($after, $this->getHashKey($other));
    }

    public function testAlternatingFilterExclusionsKeepTheirOwnKeys(): void
    {
        $db = $this->createDatabase();
        $skipJson = fn (): string => $db->skipFilters(fn (): string => $this->getHashKey($db), ['json']);

        $enabled = $this->getHashKey($db);
        $skipped = $skipJson();

        $this->assertSame($this->expectedHashKey($db, [], ['json' => true]), $skipped);
        for ($i = 0; $i < 3; $i++) {
            $this->assertSame($enabled, $this->getHashKey($db));
            $this->assertSame($skipped, $skipJson());
        }

        $db->setFiltering(false);
        $off = $this->getHashKey($db);
        $db->setFiltering(true);
        $this->assertSame($enabled, $this->getHashKey($db));
        $db->setFiltering(false);
        $this->assertSame($off, $this->getHashKey($db));
        $db->setFiltering(true);
    }

    public function testQueryCacheKeyUsesQueryCacheShape(): void
    {
        $adapter = self::createStub(FeatureAdapterStub::class);
        $adapter->method('hasFeature')->willReturnCallback(
            fn (string $feature): bool => $feature === Feature\Connection::class
        );
        $adapter->method('hostname')->willReturn('mysql-console');
        $adapter->method('getDatabase')->willReturn('console');
        $adapter->method('getNamespace')->willReturn('_39');
        $adapter->method('getTenant')->willReturn(null);

        $db = new Database($adapter, new Cache(new None()), []);

        $this->assertSame(
            'default-cache-mysql-console:console:_39::collection:ttl_cache_table:query',
            $db->getQueryCacheKey('ttl_cache_table'),
        );
    }

    public function testQueryCacheKeyCanOverrideNamespaceSegment(): void
    {
        $adapter = self::createStub(FeatureAdapterStub::class);
        $adapter->method('hasFeature')->willReturnCallback(
            fn (string $feature): bool => $feature === Feature\Connection::class
        );
        $adapter->method('hostname')->willReturn('mysql-console');
        $adapter->method('getDatabase')->willReturn('console');
        $adapter->method('getNamespace')->willReturn('');
        $adapter->method('getTenant')->willReturn(null);

        $db = new Database($adapter, new Cache(new None()), []);

        $this->assertSame(
            'default-cache-mysql-console:console:_39::collection:wafrules:query',
            $db->getQueryCacheKey('wafrules', '_39'),
        );
    }

    public function testQueryCacheFieldUsesQueryCacheShape(): void
    {
        $db = $this->createDatabase();
        $collection = new Document([
            '$id' => 'wafRules',
            'attributes' => [
                new Document(['$id' => 'projectId', 'type' => ColumnType::String->value]),
                new Document(['$id' => 'enabled', 'type' => ColumnType::Boolean->value]),
            ],
            'indexes' => [
                new Document(['$id' => 'project_enabled', 'attributes' => ['projectId', 'enabled']]),
            ],
        ]);
        $queries = [
            Query::equal('projectId', ['project-a']),
            Query::equal('enabled', [true]),
            Query::orderAsc('priority'),
        ];

        $schemaHash = Collection::fromDocument($collection)->fingerprint();
        $field = $db->getQueryCacheField($collection, $queries);
        $this->assertNotNull($field);

        $this->assertStringStartsWith("{$schemaHash}:", $field);
        $this->assertStringEndsWith(':documents', $field);
        $this->assertSame(2, \substr_count($field, ':'));
    }

    public function testQueryCacheFieldChangesWithInputs(): void
    {
        $db = $this->createDatabase();

        $field = $db->getQueryCacheField(
            new Document([
                'attributes' => [new Document(['$id' => 'name', 'type' => ColumnType::String->value])],
                'indexes' => [],
            ]),
            [Query::limit(10)],
        );
        $this->assertNotNull($field);

        $this->assertNotSame(
            $field,
            $db->getQueryCacheField(
                new Document([
                    'attributes' => [new Document(['$id' => 'status', 'type' => ColumnType::String->value])],
                    'indexes' => [],
                ]),
                [Query::limit(10)],
            ),
        );
        $this->assertNotSame($field, $db->getQueryCacheField(null, [Query::limit(20)]));
        $total = $db->getQueryCacheField(null, [Query::limit(10)], 'total');
        $this->assertNotNull($total);
        $this->assertStringEndsWith(':total', $total);
    }

    public function testQueryCacheFieldChangesWithActiveAuthorizationContext(): void
    {
        $db = $this->createDatabase();

        $field = $db->getQueryCacheField(null, [Query::limit(10)]);

        $this->assertNotSame(
            $field,
            $db->getAuthorization()->skip(fn () => $db->getQueryCacheField(null, [Query::limit(10)])),
        );

        $db->getAuthorization()->addRole('user:1');

        $this->assertNotSame(
            $field,
            $db->getQueryCacheField(null, [Query::limit(10)]),
        );
    }

    public function testQueryCacheFieldReturnsNullForNonReadPermission(): void
    {
        $db = $this->createDatabase();

        $this->assertNull($db->getQueryCacheField(forPermission: PermissionType::Update));
    }

    public function testQueryCacheFieldIncludesCursorDocumentPayload(): void
    {
        $db = $this->createDatabase();

        $fieldA = $db->getQueryCacheField(null, [
            Query::orderAsc('name'),
            Query::cursorAfter(new Document([
                '$id' => 'cursor',
                'name' => 'alpha',
            ])),
        ]);
        $fieldB = $db->getQueryCacheField(null, [
            Query::orderAsc('name'),
            Query::cursorAfter(new Document([
                '$id' => 'cursor',
                'name' => 'beta',
            ])),
        ]);

        $this->assertNotSame($fieldA, $fieldB);
    }

    public function testQueryCacheFieldIncludesAmbientState(): void
    {
        $db = $this->createDatabase();
        $db->addHook(new Relationships());

        $field = $db->getQueryCacheField(null, [Query::limit(10)]);

        $this->assertNotSame(
            $field,
            $db->skipFilters(fn () => $db->getQueryCacheField(null, [Query::limit(10)]), ['json']),
        );
        $this->assertNotSame(
            $field,
            $db->skipRelationships(fn () => $db->getQueryCacheField(null, [Query::limit(10)])),
        );
    }

    public function testQueryCacheFieldValidatesQueryTypes(): void
    {
        $this->expectException(QueryException::class);

        $db = $this->createDatabase();
        $queries = ['invalid'];

        /** @phpstan-ignore-next-line intentionally passing invalid query type */
        $db->getQueryCacheField(null, $queries);
    }


    public function testParseHostname(): void
    {
        $hostname = 'database_db_nyc3_self_hosted_0_0';

        $adapter = self::createStub(FeatureAdapterStub::class);
        $adapter->method('hasFeature')->willReturnCallback(
            fn (string $feature): bool => $feature === Feature\Connection::class
        );
        $adapter->method('hostname')->willReturn($hostname);
        $adapter->method('getDatabase')->willReturn('appwrite');
        $adapter->method('getTenant')->willReturn(999);
        $adapter->method('hasSharedTables')->willReturn(true);
        $adapter->method('getNamespace')->willReturn('_ns');

        $db = new Database($adapter, new Cache(new None()), []);

        /**
         * Check DSN is parsed correctly
         */
        [$collectionKey, $documentKey] = $db->getCacheKeys('users');
        $this->assertEquals('default-cache-database_db_nyc3_self_hosted_0_0:appwrite:_ns:999:collection:users', $collectionKey);
        $this->assertEquals('', $documentKey);

        $db->setGlobalCollections(['users']);
        $this->assertEquals(['users'], $db->getGlobalCollections());

        /**
         * Check that tenant 999 exists
         */

        [$collectionKey, $documentKey] = $db->getCacheKeys(Database::METADATA, 'audit');
        $this->assertEquals('default-cache-database_db_nyc3_self_hosted_0_0:appwrite:_ns:999:collection:_metadata', $collectionKey);
        $this->assertEquals('default-cache-database_db_nyc3_self_hosted_0_0:appwrite:_ns:999:collection:_metadata:audit', $documentKey);

        /**
         * Check that tenant 999 was removed
         */
        [$collectionKey, $documentKey] = $db->getCacheKeys(Database::METADATA, 'users');
        $this->assertEquals('default-cache-database_db_nyc3_self_hosted_0_0:appwrite:_ns::collection:_metadata', $collectionKey);
        $this->assertEquals('default-cache-database_db_nyc3_self_hosted_0_0:appwrite:_ns::collection:_metadata:users', $documentKey);
    }
}
