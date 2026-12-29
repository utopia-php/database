<?php

namespace Tests\E2E\Adapter\Scopes;

use Closure;
use Redis;
use Utopia\Cache\Adapter\Redis as RedisCache;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\IntegerWidth;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

/**
 * Reads of attributes with the `encrypt` filter, under a filter that stores each value under a random prefix, as
 * encryption with a random IV does: equal values are stored apart.
 */
trait EncryptedReadTests
{
    private function addEncryptFilter(): void
    {
        Database::addFilter(
            'encrypt',
            static fn (mixed $value): mixed => \is_string($value) ? \bin2hex(\random_bytes(8)).'|'.\base64_encode($value) : $value,
            static fn (mixed $value): mixed => \is_string($value) ? \base64_decode(\substr($value, 17)) : $value,
        );
    }

    /**
     * Creates a collection of three documents, each with an encrypted `secret`, a plain `label` shared by the
     * first two, and a `position`.
     */
    private function createEncryptedCollection(Database $database, string $collection): void
    {
        $this->addEncryptFilter();

        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'secret', size: 255, filters: ['encrypt']),
            Attribute::string(key: 'label', size: 64),
            Attribute::string(key: 'owner', size: 64),
            Attribute::integer(key: 'position', width: IntegerWidth::Bits64),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        foreach (['a' => 'shared', 'b' => 'shared', 'c' => 'alone'] as $id => $label) {
            $database->createDocument($collection, new Document([
                '$id' => $collection.'_'.$id,
                'secret' => 'secret-'.$id,
                'label' => $label,
                'owner' => $collection.'_'.$id,
                'position' => \ord($id),
            ]));
        }
    }

    public function testAggregateRefusesEncryptedAttributeExceptCount(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encAgg'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach ([
            Query::min('secret'),
            Query::max('secret'),
            Query::sum('secret'),
            Query::avg('secret'),
            Query::countDistinct('secret'),
        ] as $query) {
            try {
                $database->aggregate($collection, [$query]);
                $this->fail($query->getMethod()->value.' aggregated an encrypted attribute');
            } catch (QueryException $e) {
                $this->assertStringContainsString('Cannot aggregate encrypted attribute: secret', $e->getMessage());
            }
        }

        try {
            $database->aggregate($collection, [
                Query::join($collection, 'j', [Query::on('owner', '$id')]),
                Query::max('j.secret'),
            ]);
            $this->fail('max aggregated an encrypted joined attribute');
        } catch (QueryException $e) {
            $this->assertStringContainsString('Cannot aggregate encrypted attribute: j.secret', $e->getMessage());
        }

        $rows = $database->aggregate($collection, [Query::count('secret', 'secrets')]);
        $this->assertSame(3, $rows[0]['secrets']);
    }

    public function testSumRefusesAnEncryptedNumericAttribute(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->addEncryptFilter();
        $collection = 'encSum'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::integer(key: 'amount', width: IntegerWidth::Bits64, filters: ['encrypt']),
            Attribute::string(key: 'owner', size: 64),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())], documentSecurity: false));

        foreach ([
            'amount' => [],
            'j.amount' => [Query::join($collection, 'j', [Query::on('owner', '$id')])],
        ] as $attribute => $queries) {
            try {
                $database->sum($collection, $attribute, $queries);
                $this->fail('sum() added up encrypted attribute '.$attribute);
            } catch (QueryException $e) {
                $this->assertSame('Invalid query: Cannot aggregate encrypted attribute: '.$attribute, $e->getMessage());
            }
        }
    }

    /**
     * Creates a collection with an encrypted `code` the collection read does not declare, so a bare `code` is the
     * join's that reads it.
     */
    private function createEncryptedCodes(Database $database, string $collection): void
    {
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'code', size: 255, filters: ['encrypt']),
            Attribute::string(key: 'owner', size: 64),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())], documentSecurity: false));
    }

    /**
     * Equal encrypted values are stored apart, so a group of one is a group of its document: a group by an encrypted
     * attribute is refused, as an aggregate of one is.
     */
    public function testGroupByRefusesAnEncryptedAttribute(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encGrp'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        $codes = 'encCod'.\substr(\uniqid(), -6);
        $this->createEncryptedCodes($database, $codes);

        foreach ([
            'secret' => [Query::groupBy(['secret'])],
            'j.secret' => [Query::join($collection, 'j', [Query::on('owner', '$id')]), Query::groupBy(['label', 'j.secret'])],
            'code' => [Query::join($codes, 'c', [Query::on('owner', 'owner')]), Query::groupBy(['code'])],
        ] as $attribute => $queries) {
            try {
                $database->aggregate($collection, [Query::count('*', 'total'), ...$queries]);
                $this->fail('Grouped by encrypted attribute '.$attribute);
            } catch (QueryException $e) {
                $this->assertStringContainsString('Cannot group by encrypted attribute: '.$attribute, $e->getMessage());
            }
        }

        $rows = $database->aggregate($collection, [Query::count('secret', 'secrets'), Query::groupBy(['label'])]);
        $this->assertEqualsCanonicalizing([1, 2], \array_column($rows, 'secrets'));
    }

    /**
     * A distinct read compares stored values, and equal encrypted values are stored apart: a distinct read naming
     * an encrypted attribute is refused. One that names none still decodes what it returns.
     */
    public function testDistinctRefusesAnEncryptedSelection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encDis'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        foreach ([
            'secret' => [Query::select(['secret'])],
            'secret ' => [Query::select(['$id', 'secret'])],
            'j.secret' => [Query::join($collection, 'j', [Query::on('owner', '$id')]), Query::select(['label', 'j.secret'])],
        ] as $attribute => $queries) {
            try {
                $database->find($collection, [Query::distinct(), ...$queries]);
                $this->fail('A distinct read selected encrypted attribute '.$attribute);
            } catch (QueryException $e) {
                $this->assertStringContainsString('Cannot select distinct encrypted attribute: '.\trim($attribute), $e->getMessage());
            }
        }

        $this->assertEqualsCanonicalizing(['shared', 'alone'], \array_map(static fn (Document $row): mixed => $row->getAttribute('label'), $database->find($collection, [Query::distinct(), Query::select(['label'])])));
        $rows = $database->find($collection, [Query::distinct(), Query::select(['*'])]);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rows));
        $rows = $database->find($collection, [Query::select(['secret'])]);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rows));
    }

    /**
     * count() and sum() over distinct rows read the rows find() returns, so they refuse the selections it refuses.
     */
    public function testCountAndSumRefuseADistinctEncryptedSelection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encCnt'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach ([
            'secret' => [Query::select(['position', 'secret'])],
            'j.secret' => [Query::join($collection, 'j', [Query::on('owner', '$id')]), Query::select(['position', 'j.secret'])],
        ] as $attribute => $queries) {
            foreach ([
                'count' => static fn (): int => $database->count($collection, [Query::distinct(), ...$queries]),
                'sum' => static fn (): int|float => $database->sum($collection, 'position', [Query::distinct(), ...$queries]),
            ] as $method => $read) {
                try {
                    $read();
                    $this->fail($method.'() read distinct encrypted attribute '.$attribute);
                } catch (QueryException $e) {
                    $this->assertSame('Cannot select distinct encrypted attribute: '.$attribute, $e->getMessage());
                }
            }
        }

        $this->assertSame(2, $database->count($collection, [Query::distinct(), Query::select(['label'])]));
        $this->assertSame(3, $database->count($collection, [Query::distinct(), Query::select(['*'])]));
        $this->assertEquals(\ord('a') + \ord('b') + \ord('c'), $database->sum($collection, 'position', [Query::distinct(), Query::select(['position'])]));
        $this->assertSame(3, $database->count($collection, [Query::select(['secret'])]));
    }

    private function redis(int $index): Redis
    {
        $redis = new Redis();
        $redis->connect('redis', 6379);
        $redis->select($index);

        return $redis;
    }

    /**
     * A database on the same adapter whose cache is the given Redis.
     */
    private function cachedIn(Database $database, Redis $redis): Database
    {
        return (new Database($database->getAdapter(), new Cache((new RedisCache($redis))->setMaxRetries(3))))
            ->setAuthorization($database->getAuthorization());
    }

    /**
     * What Redis holds of a cached document, by its field.
     *
     * @return array<string, string>
     */
    private function cachedEntries(Redis $redis, Database $database, string $collection, string $id): array
    {
        $stored = $redis->hGetAll(\strtolower($database->getCacheKeys($collection, $id)[1]));
        $entries = [];
        foreach (\is_array($stored) ? $stored : [] as $field => $entry) {
            if (\preg_match('/^[0-9a-f]{32}$/', (string) $field) === 1) {
                $entries[(string) $field] = $entry;
            }
        }

        return $entries;
    }

    /**
     * Creates a collection with a document `team`, whose `members` are what the filter returns when it is read.
     *
     * @param  Closure(Database): mixed  $members
     */
    private function createEmbeddingCollection(Database $database, string $collection, Closure $members): void
    {
        $filter = $collection.'Members';
        Database::addFilter($filter, static fn (mixed $value): null => null, static fn (): null => null);
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'name', size: 64),
            Attribute::string(key: 'members', size: 64, filters: [$filter]),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $database->createDocument($collection, new Document(['$id' => 'team', 'name' => 'first']));

        Database::addFilter(
            $filter,
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): mixed => $members($database),
        );
    }

    /**
     * @return array<mixed>
     */
    private static function memberSecrets(Document $team): array
    {
        $members = $team->getAttribute('members');
        self::assertIsArray($members);

        return \array_map(static fn (mixed $member): mixed => $member instanceof Document ? $member->getAttribute('secret') : null, $members);
    }

    public function testTheCacheHoldsEncryptedValuesAsStored(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'encRaw'.\substr(\uniqid(), -6);
        $teams = 'encTea'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        $this->createEmbeddingCollection($database, $teams, static fn (Database $database): array => $database->find($collection));

        $redis = $this->redis(14);
        $cached = $this->cachedIn($database, $redis);
        foreach ([[$collection, $collection.'_a', ['secret-a']], [$teams, 'team', ['secret-a', 'secret-b', 'secret-c']]] as [$name, $id, $secrets]) {
            $cached->getDocument($name, $id);
            $entries = $this->cachedEntries($redis, $cached, $name, $id);
            $this->assertCount(1, $entries, $name);
            $entry = \stripslashes(\implode('', $entries));
            foreach ($secrets as $secret) {
                $this->assertStringContainsString(\base64_encode($secret), $entry);
                $this->assertStringNotContainsString($secret, $entry);
            }
        }
    }

    public function testACacheMissAndAHitReturnDecryptedValues(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'encHit'.\substr(\uniqid(), -6);
        $teams = 'encTeb'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        $this->createEmbeddingCollection($database, $teams, static fn (Database $database): array => $database->find($collection));

        $cached = $this->cachedIn($database, $this->redis(14));
        $other = $this->cachedIn($database, $this->redis(13));
        foreach (['miss', 'hit'] as $read) {
            $document = $cached->getDocument($collection, $collection.'_a');
            $this->assertSame(['shared', 'secret-a'], [$document->getAttribute('label'), $document->getAttribute('secret')], $read);
            $team = $cached->getDocument($teams, 'team');
            $this->assertSame('first', $team->getAttribute('name'), $read);
            $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], self::memberSecrets($team), $read);

            // With another cache, so only a read that misses this one sees it.
            $other->updateDocument($collection, $collection.'_a', new Document(['label' => 'changed']));
            $other->updateDocument($teams, 'team', new Document(['name' => 'changed']));
        }
    }

    public function testAFilterCannotWriteToAnEncryptedCollection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'encRef'.\substr(\uniqid(), -6);
        $teams = 'encTec'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        $id = $collection.'_a';
        $changed = static fn (): Document => new Document(['label' => 'changed']);
        $created = static fn (): Document => new Document(['$id' => $collection.'_d', 'secret' => 'secret-d', 'label' => 'new', 'owner' => '', 'position' => 1]);
        $writes = [
            'create' => static fn (Database $database): mixed => $database->createDocument($collection, $created()),
            'bulk create' => static fn (Database $database): mixed => $database->createDocuments($collection, [$created()]),
            'update' => static fn (Database $database): mixed => $database->updateDocument($collection, $id, $changed()),
            'bulk update' => static fn (Database $database): mixed => $database->updateDocuments($collection, $changed()),
            'increase' => static fn (Database $database): mixed => $database->increaseDocumentAttribute($collection, $id, 'position'),
            'decrease' => static fn (Database $database): mixed => $database->decreaseDocumentAttribute($collection, $id, 'position'),
            'delete' => static fn (Database $database): mixed => $database->deleteDocument($collection, $id),
            'bulk delete' => static fn (Database $database): mixed => $database->deleteDocuments($collection),
            'update in a transaction' => static fn (Database $database): mixed => $database->withTransaction(static fn (): Document => $database->updateDocument($collection, $id, $changed())),
        ];
        if ($database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $writes['upsert'] = static fn (Database $database): mixed => $database->upsertDocument($collection, $created());
            $writes['bulk upsert'] = static fn (Database $database): mixed => $database->upsertDocuments($collection, [$created()]);
        }
        /** @var (Closure(Database): mixed)|null $write */
        $write = null;
        $this->createEmbeddingCollection($database, $teams, static function (Database $database) use (&$write): null {
            if ($write !== null) {
                $write($database);
            }

            return null;
        });

        $rows = static fn (): array => \array_map(static fn (Document $row): array => $row->getArrayCopy(), $database->find($collection, [Query::orderAsc('$id')]));
        $before = $rows();
        $this->assertCount(3, $before);
        foreach ($writes as $name => $write) {
            try {
                $database->getDocument($teams, 'team');
                $this->fail('A filter wrote to an encrypted collection: '.$name);
            } catch (DatabaseException $e) {
                $this->assertSame('Cannot write to collection "'.$collection.'" while a filter decodes a document: attribute "secret" is encrypted. Write after the read has returned.', $e->getMessage(), $name);
            }
            $this->assertEquals($before, $rows(), $name);
        }
    }

    public function testAFilterWritesToACollectionThatIsNotEncrypted(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'encAnd'.\substr(\uniqid(), -6);
        $plain = 'encPla'.\substr(\uniqid(), -6);
        $teams = 'encTed'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        $database->createCollection(Collection::create(id: $plain, attributes: [
            Attribute::string(key: 'name', size: 64),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $this->createEmbeddingCollection($database, $teams, static function (Database $database) use ($collection, $plain): array {
            $database->createDocument($plain, new Document(['$id' => 'log', 'name' => 'created']));
            $database->updateDocument($plain, 'log', new Document(['name' => 'updated']));

            return $database->find($collection);
        });

        $team = $database->getDocument($teams, 'team');
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], self::memberSecrets($team));
        $this->assertSame('updated', $database->getDocument($plain, 'log')->getAttribute('name'));
    }

    public function testACachedDocumentOfAnOlderVersionIsNotRead(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'encOld'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        $id = $collection.'_a';

        $cached = $this->cachedIn($database, $this->redis(14));
        $cached->getDocument($collection, $id);
        [, $key, $hashKey] = $cached->getCacheKeys($collection, $id);
        $entry = null;
        foreach ($cached->getCache()->list($key) as $field) {
            $entry ??= $cached->getCache()->load($key, Database::TTL, $field);
        }
        $this->assertIsArray($entry);
        $this->assertIsArray($entry['document'] ?? null);

        // The field, and the decoded copy, that versions before this one wrote.
        $older = \md5($hashKey);
        $entry['field'] = $older;
        $entry['document'] = [...$entry['document'], 'label' => 'older', 'secret' => 'older'];
        $cached->getCache()->save($key, $entry, $older);

        $document = $cached->getDocument($collection, $id);
        $this->assertSame(['shared', 'secret-a'], [$document->getAttribute('label'), $document->getAttribute('secret')]);
    }
}
