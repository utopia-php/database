<?php

namespace Tests\E2E\Adapter\Scopes;

use Exception;
use PDO;
use PDOException;
use Throwable;
use Utopia\Cache\Adapter\None as NoneCacheAdapter;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Adapter\MariaDB;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\Mongo;
use Utopia\Database\Adapter\MySQL;
use Utopia\Database\Adapter\Pool;
use Utopia\Database\Adapter\Postgres;
use Utopia\Database\Adapter\Redis;
use Utopia\Database\Adapter\SQL;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update as AttributeUpdate;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Collection\Update as CollectionUpdate;
use Utopia\Database\Database;
use Utopia\Database\DateTime;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Character as CharacterException;
use Utopia\Database\Exception\Conflict as ConflictException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Exception\Timeout as TimeoutException;
use Utopia\Database\Exception\Type as TypeException;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Filter;
use Utopia\Database\Format;
use Utopia\Database\Id;
use Utopia\Database\Index;
use Utopia\Database\IntegerWidth;
use Utopia\Database\Operator;
use Utopia\Database\PDO as DatabasePDO;
use Utopia\Database\Permission;
use Utopia\Database\PermissionType;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\SetType;
use Utopia\Database\Validator\Structure;
use Utopia\Query\CursorDirection;
use Utopia\Query\Method;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;
use Utopia\Query\Schema\IndexType;
use Utopia\Validator\Range;

trait DocumentTests
{
    private const string COUNTER_INTEGER_RANGE = 'counterIntegerRange';

    private const string COUNTER_BIG_INTEGER_RANGE = 'counterBigIntegerRange';

    private const string COUNTER_DOUBLE_RANGE = 'counterDoubleRange';

    private static string $moviesCollection = '';

    private static string $documentsCollection = '';

    private static string $incDecCollection = '';

    protected function getMoviesCollection(): string
    {
        if (self::$moviesCollection === '') {
            self::$moviesCollection = 'movies_' . uniqid();
        }
        return self::$moviesCollection;
    }

    protected function getDocumentsCollection(): string
    {
        if (self::$documentsCollection === '') {
            self::$documentsCollection = 'documents_' . uniqid();
        }
        return self::$documentsCollection;
    }

    protected function getIncDecCollection(): string
    {
        if (self::$incDecCollection === '') {
            self::$incDecCollection = 'increase_decrease_' . uniqid();
        }
        return self::$incDecCollection;
    }

    private static bool $documentsFixtureInit = false;

    private static ?Document $documentsFixtureDoc = null;

    /**
     * Create the $this->getDocumentsCollection() collection with standard attributes and a test document.
     * Cached for non-functional mode backward compatibility.
     */
    protected function initDocumentsFixture(?string $collection = null): Document
    {
        $cache = $collection === null;
        if ($cache && self::$documentsFixtureInit && self::$documentsFixtureDoc !== null) {
            return clone self::$documentsFixtureDoc;
        }

        $database = $this->getDatabase();
        $collection ??= $this->getDocumentsCollection();

        $database->createCollection(Collection::create(id: $collection));

        $database->createAttribute($collection, Attribute::string(key: 'string', size: 128, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'integer_signed', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'integer_unsigned', required: true, signed: false));
        $database->createAttribute($collection, Attribute::integer(key: 'bigint_signed', width: IntegerWidth::Bits64, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'bigint_unsigned', width: IntegerWidth::Bits64, required: true, signed: false));
        $database->createAttribute($collection, Attribute::double(key: 'float_signed', required: true));
        $database->createAttribute($collection, Attribute::double(key: 'float_unsigned', required: true, signed: false));
        $database->createAttribute($collection, Attribute::boolean(key: 'boolean', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'colors', size: 32, required: true, array: true));
        $database->createAttribute($collection, Attribute::string(key: 'empty', size: 32, array: true));
        $database->createAttribute($collection, Attribute::string(key: 'with-dash', size: 128));
        $database->createAttribute($collection, Attribute::id(key: 'id'));

        $sequence = '1000000';
        if ($database->getIdAttributeType() === ColumnType::Uuid7) {
            $sequence = '01890dd5-7331-7f3a-9c1b-123456789abc';
        }

        $document = $database->createDocument($collection, new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::read(Role::user(Id::custom('1'))),
                Permission::read(Role::user(Id::custom('2'))),
                Permission::create(Role::any()),
                Permission::create(Role::user(Id::custom('1x'))),
                Permission::create(Role::user(Id::custom('2x'))),
                Permission::update(Role::any()),
                Permission::update(Role::user(Id::custom('1x'))),
                Permission::update(Role::user(Id::custom('2x'))),
                Permission::delete(Role::any()),
                Permission::delete(Role::user(Id::custom('1x'))),
                Permission::delete(Role::user(Id::custom('2x'))),
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -5.55,
            'float_unsigned' => 5.55,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
            'empty' => [],
            'with-dash' => 'Works',
            'id' => $sequence,
        ]));

        if ($cache) {
            self::$documentsFixtureInit = true;
            self::$documentsFixtureDoc = $document;
        }

        return $document;
    }

    private static bool $moviesFixtureInit = false;

    private static ?string $moviesFixtureSequence = null;

    /**
     * Create the movies collection with standard test data.
     */
    protected function initMoviesFixture(): string
    {
        if (self::$moviesFixtureInit && self::$moviesFixtureSequence !== null) {
            $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
            $this->getDatabase()->getAuthorization()->addRole('user:x');
            return self::$moviesFixtureSequence;
        }

        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
        $this->getDatabase()->getAuthorization()->addRole('user:x');
        $database = $this->getDatabase();
        $collection = $this->getMoviesCollection();

        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::update(Role::users()),
        ]));

        $database->createAttribute($collection, Attribute::string(key: 'name', size: 128, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'director', size: 128, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'year', required: true));
        $database->createAttribute($collection, Attribute::double(key: 'price', required: true));
        $database->createAttribute($collection, Attribute::boolean(key: 'active', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'genres', size: 32, required: true, array: true));
        $database->createAttribute($collection, Attribute::string(key: 'with-dash', size: 128, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'nullable', size: 128));

        $permissions = [
            Permission::read(Role::any()),
            Permission::read(Role::user('1')),
            Permission::read(Role::user('2')),
            Permission::create(Role::any()),
            Permission::create(Role::user('1x')),
            Permission::create(Role::user('2x')),
            Permission::update(Role::any()),
            Permission::update(Role::user('1x')),
            Permission::update(Role::user('2x')),
            Permission::delete(Role::any()),
            Permission::delete(Role::user('1x')),
            Permission::delete(Role::user('2x')),
        ];

        $document = $database->createDocument($collection, new Document([
            '$id' => Id::custom('frozen'),
            '$permissions' => $permissions,
            'name' => 'Frozen',
            'director' => 'Chris Buck & Jennifer Lee',
            'year' => 2013,
            'price' => 39.50,
            'active' => true,
            'genres' => ['animation', 'kids'],
            'with-dash' => 'Works',
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => $permissions,
            'name' => 'Frozen II',
            'director' => 'Chris Buck & Jennifer Lee',
            'year' => 2019,
            'price' => 39.50,
            'active' => true,
            'genres' => ['animation', 'kids'],
            'with-dash' => 'Works',
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => $permissions,
            'name' => 'Captain America: The First Avenger',
            'director' => 'Joe Johnston',
            'year' => 2011,
            'price' => 25.94,
            'active' => true,
            'genres' => ['science fiction', 'action', 'comics'],
            'with-dash' => 'Works2',
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => $permissions,
            'name' => 'Captain Marvel',
            'director' => 'Anna Boden & Ryan Fleck',
            'year' => 2019,
            'price' => 25.99,
            'active' => true,
            'genres' => ['science fiction', 'action', 'comics'],
            'with-dash' => 'Works2',
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => $permissions,
            'name' => 'Work in Progress',
            'director' => 'TBD',
            'year' => 2025,
            'price' => 0.0,
            'active' => false,
            'genres' => [],
            'with-dash' => 'Works3',
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => [
                Permission::read(Role::user('x')),
                Permission::create(Role::any()),
                Permission::create(Role::user('1x')),
                Permission::create(Role::user('2x')),
                Permission::update(Role::any()),
                Permission::update(Role::user('1x')),
                Permission::update(Role::user('2x')),
                Permission::delete(Role::any()),
                Permission::delete(Role::user('1x')),
                Permission::delete(Role::user('2x')),
            ],
            'name' => 'Work in Progress 2',
            'director' => 'TBD',
            'year' => 2026,
            'price' => 0.0,
            'active' => false,
            'genres' => [],
            'with-dash' => 'Works3',
            'nullable' => 'Not null',
        ]));

        $sequence = $document->getSequence();
        $this->assertNotNull($sequence);
        self::$moviesFixtureInit = true;
        self::$moviesFixtureSequence = $sequence;

        return self::$moviesFixtureSequence;
    }

    private static bool $incDecFixtureInit = false;

    private static ?Document $incDecFixtureDoc = null;

    /**
     * Create the increase_decrease collection and perform initial operations.
     */
    protected function initIncreaseDecreaseFixture(): Document
    {
        if (self::$incDecFixtureInit && self::$incDecFixtureDoc !== null) {
            return self::$incDecFixtureDoc;
        }

        $database = $this->getDatabase();
        $collection = $this->getIncDecCollection();

        $database->createCollection(Collection::create(id: $collection));

        $database->createAttribute($collection, Attribute::integer(key: 'increase', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'decrease', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'increase_text', required: true));
        $database->createAttribute($collection, Attribute::double(key: 'increase_float', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'sizes', width: IntegerWidth::Bits64, array: true));

        $document = $database->createDocument($collection, new Document([
            'increase' => 100,
            'decrease' => 100,
            'increase_float' => 100,
            'increase_text' => 'some text',
            'sizes' => [10, 20, 30],
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]));

        $database->increaseDocumentAttribute($collection, $document->getId(), 'increase', 1, 101);
        $database->decreaseDocumentAttribute($collection, $document->getId(), 'decrease', 1, 98);
        $database->increaseDocumentAttribute($collection, $document->getId(), 'increase_float', 5.5, 110);
        $database->decreaseDocumentAttribute($collection, $document->getId(), 'increase_float', 1.1, 100);

        $document = $database->getDocument($collection, $document->getId());

        self::$incDecFixtureInit = true;
        self::$incDecFixtureDoc = $document;

        return $document;
    }

    public function testDocumentWithANullRequiredAttributeStaysUpdatable(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'storedNullRequired';
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'title', size: 64),
            Attribute::string(key: 'note', size: 64),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        try {
            $database->createDocument($collection, new Document(['$id' => 'legacy', 'note' => 'first']));
            $database->updateAttribute($collection, 'title', new AttributeUpdate(required: true));

            $updated = $database->updateDocument($collection, 'legacy', new Document(['note' => 'second']));
            $this->assertSame('second', $updated->getAttribute('note'));
            $this->assertNull($updated->getAttribute('title'));

            if ($database->getAdapter()->hasFeature(Feature\Upserts::class)) {
                $upserted = $database->upsertDocument($collection, new Document(['$id' => 'legacy', 'note' => 'third']));
                $this->assertSame('third', $upserted->getAttribute('note'));
                $this->assertNull($upserted->getAttribute('title'));
            }

            try {
                $database->createDocument($collection, new Document(['$id' => 'fresh', 'note' => 'first']));
                $this->fail('A new document must hold a value for a required attribute');
            } catch (StructureException $error) {
                $this->assertSame('Invalid document structure: Missing required attribute "title"', $error->getMessage());
            }

            $database->updateDocument($collection, 'legacy', new Document(['title' => 'named']));
            try {
                $database->updateDocument($collection, 'legacy', new Document(['title' => null]));
                $this->fail('A stored value of a required attribute must not be cleared');
            } catch (StructureException $error) {
                $this->assertSame('Invalid document structure: Missing required attribute "title"', $error->getMessage());
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    /**
     * MySQL's default utf8mb4 collation is NO PAD, which ignores max_sort_length: ordering by a text attribute
     * sorts on each whole value, and a value larger than the sort buffer fails the read with "Out of sort memory".
     */
    public function testOrderByTextValueLargerThanTheSortBuffer(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'orderLargeText';
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'body', size: 1_000_000, required: false),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ], documentSecurity: false));

        try {
            foreach (['c', 'a', 'b'] as $letter) {
                $database->createDocument($collection, new Document(['$id' => $letter, 'body' => \str_repeat($letter, 600_000)]));
            }

            $id = static fn (Document $document): string => $document->getId();

            $this->assertSame(['a', 'b', 'c'], \array_map($id, $database->find($collection, [Query::orderAsc('body')])));
            $this->assertSame(['c', 'b', 'a'], \array_map($id, $database->find($collection, [Query::orderDesc('body')])));
            $this->assertSame(['b', 'c'], \array_map($id, $database->find($collection, [Query::orderAsc('body'), Query::cursorAfter($database->getDocument($collection, 'a'))])));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    /**
     * A sort on a text attribute may read only its leading characters. A cursor has to compare the same characters, or
     * the rows the sort ties are skipped or repeated.
     */
    public function testCursorPagesTextValuesSharingALongPrefix(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'cursorLongPrefix';
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'body', size: 100_000, required: false),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));

        try {
            // Suffixes out of insertion order, behind prefixes shorter and longer than each engine's sort key.
            foreach ([100, 300, 700, 1100] as $length) {
                foreach (['z', 'a', 'm'] as $suffix) {
                    $database->createDocument($collection, new Document([
                        '$id' => $suffix.$length,
                        'body' => \str_repeat('é', $length).$suffix,
                    ]));
                }
            }

            $id = static fn (Document $document): string => $document->getId();

            foreach ([Query::orderAsc('body'), Query::orderDesc('body')] as $order) {
                $expected = \array_map($id, $database->find($collection, [$order]));
                $this->assertCount(12, $expected);

                $after = [];
                $cursor = null;
                while (\count($after) <= 12) {
                    $page = $database->find($collection, [$order, Query::limit(1), ...($cursor === null ? [] : [Query::cursorAfter($cursor)])]);
                    if ($page === []) {
                        break;
                    }
                    $cursor = $page[0];
                    $after[] = $cursor->getId();
                }
                $this->assertSame($expected, $after);

                $before = [];
                $cursor = $database->getDocument($collection, $expected[11]);
                while (\count($before) <= 12) {
                    $page = $database->find($collection, [$order, Query::limit(1), Query::cursorBefore($cursor)]);
                    if ($page === []) {
                        break;
                    }
                    $cursor = $page[0];
                    \array_unshift($before, $cursor->getId());
                }
                $this->assertSame(\array_slice($expected, 0, 11), $before);
            }

            $this->assertSame(12, $database->deleteDocuments($collection, [Query::orderAsc('body')], batchSize: 1));
            $this->assertSame([], $database->find($collection));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    /**
     * The same over a join, whose read picks the main rows its page can reach before it joins them.
     */
    public function testCursorPagesJoinedRowsOfTextValuesSharingALongPrefix(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $main = 'cursorPrefixMain';
        $joined = 'cursorPrefixJoined';
        $permissions = [Permission::create(Role::any()), Permission::read(Role::any())];

        try {
            $database->createCollection(Collection::create(id: $main, attributes: [
                Attribute::string(key: 'body', size: 100_000, required: false),
            ], permissions: $permissions, documentSecurity: false));
            $database->createCollection(Collection::create(id: $joined, attributes: [
                Attribute::string(key: 'main', size: 36, required: true),
            ], permissions: $permissions, documentSecurity: false));

            foreach (['z', 'a', 'm'] as $suffix) {
                $database->createDocument($main, new Document(['$id' => $suffix, 'body' => \str_repeat('é', 1100).$suffix]));
                foreach ([1, 2] as $number) {
                    $database->createDocument($joined, new Document(['$id' => $suffix.$number, 'main' => $suffix]));
                }
            }
            $database->createDocument($main, new Document(['$id' => 'none', 'body' => null]));

            $row = static fn (Document $document): string => \json_encode([$document->getId(), $document->getAttribute('j.$id')], JSON_THROW_ON_ERROR);

            foreach ([Query::orderAsc('body'), Query::orderDesc('body')] as $order) {
                $queries = [
                    Query::leftJoin($joined, 'j', [Query::on('$id', 'main')]),
                    $order,
                    Query::orderAsc('$sequence'),
                    Query::orderAsc('j.$id'),
                ];
                $expected = \array_map($row, $database->find($main, $queries));
                $this->assertCount(7, $expected);

                $paged = [];
                $cursor = null;
                while (\count($paged) <= 7) {
                    $page = $database->find($main, [...$queries, Query::limit(1), ...($cursor === null ? [] : [Query::cursorAfter($cursor)])]);
                    if ($page === []) {
                        break;
                    }
                    $cursor = $page[0];
                    $paged[] = $row($cursor);
                }
                $this->assertSame($expected, $paged);
            }
        } finally {
            $database->deleteCollection($joined);
            $database->deleteCollection($main);
        }
    }

    /**
     * A distinct row has no `$sequence` to tell it from one its order ties, so a distinct read orders by whole values.
     * MariaDB itself sorts a text value on its leading max_sort_length bytes only, and ties these.
     */
    public function testCursorPagesDistinctTextValuesSharingALongPrefix(): void
    {
        $database = $this->getDatabase();

        $adapter = $database->getAdapter();

        if (
            ! $adapter->supports(Capability::DefinedAttributes)
            || ! $adapter->supports(Capability::Aggregations)
            || ($adapter instanceof MariaDB && ! $adapter instanceof MySQL)
        ) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'cursorDistinctPrefix';
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'body', size: 100_000, required: false),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ], documentSecurity: false));

        try {
            foreach (['z', 'a', 'm', 'a'] as $suffix) {
                $database->createDocument($collection, new Document(['body' => \str_repeat('x', 300).$suffix]));
            }

            foreach ([[Query::orderAsc('body'), ['a', 'm', 'z']], [Query::orderDesc('body'), ['z', 'm', 'a']]] as [$order, $expected]) {
                $paged = [];
                $cursor = null;
                while (\count($paged) <= 3) {
                    $page = $database->find($collection, [
                        Query::distinct(),
                        Query::select(['body']),
                        $order,
                        Query::limit(1),
                        ...($cursor === null ? [] : [Query::cursorAfter($cursor)]),
                    ]);
                    if ($page === []) {
                        break;
                    }
                    $cursor = $page[0];
                    $body = $cursor->getAttribute('body');
                    $this->assertIsString($body);
                    $paged[] = \substr($body, -1);
                }
                $this->assertSame($expected, $paged);
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testAllDigitAttributeKeysKeepTheirValues(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'allDigitKeys';
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'title', size: 64, required: false),
            Attribute::string(key: '0', size: 64, required: false),
            Attribute::string(key: '333', size: 64, required: false),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        $digits = static fn (Document $document): array => [
            'title' => $document->getAttribute('title'),
            '0' => $document->getAttribute('0'),
            '333' => $document->getAttribute('333'),
        ];

        try {
            $database->createDocument($collection, (new Document(['$id' => 'one', 'title' => 'first']))->setAttribute('0', 'zero')->setAttribute('333', 'three'));
            $database->createDocuments($collection, [(new Document(['$id' => 'two', 'title' => 'second']))->setAttribute('0', 'nought')->setAttribute('333', 'thirty')]);

            $this->assertSame(['title' => 'first', '0' => 'zero', '333' => 'three'], $digits($database->getDocument($collection, 'one')));
            $this->assertSame(
                [['title' => 'first', '0' => 'zero', '333' => 'three'], ['title' => 'second', '0' => 'nought', '333' => 'thirty']],
                \array_map($digits, $database->find($collection, [Query::orderAsc('title')])),
            );

            $database->updateDocument($collection, 'one', new Document(['title' => 'renamed']));
            $this->assertSame(['title' => 'renamed', '0' => 'zero', '333' => 'three'], $digits($database->getDocument($collection, 'one')), 'An update of another attribute keeps the all-digit ones');

            $database->updateDocument($collection, 'one', (new Document())->setAttribute('333', 'changed'));
            $this->assertSame(['title' => 'renamed', '0' => 'zero', '333' => 'changed'], $digits($database->getDocument($collection, 'one')), 'An update of 333 lands on 333, not on 0');

            $database->updateDocuments($collection, (new Document())->setAttribute('333', 'bulk'), [Query::equal('$id', ['two'])]);
            $this->assertSame(['title' => 'second', '0' => 'nought', '333' => 'bulk'], $digits($database->getDocument($collection, 'two')));

            // The utopia extension's query builder drops integer column names from the conflict update list.
            if ($database->getAdapter()->hasFeature(Feature\Upserts::class) && ! \extension_loaded('utopia')) {
                $database->upsertDocuments($collection, [(new Document(['$id' => 'two', 'title' => 'second']))->setAttribute('0', 'nought')->setAttribute('333', 'upserted')]);
                $this->assertSame(['title' => 'second', '0' => 'nought', '333' => 'upserted'], $digits($database->getDocument($collection, 'two')), 'An upsert of an existing document keeps the all-digit keys');
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testBigintSequence(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));

        $sequence = 5_000_000_000_000_000;
        if ($database->getIdAttributeType() === ColumnType::Uuid7) {
            $sequence = '01995753-881b-78cf-9506-2cffecf8f227';
        }

        $document = $database->createDocument(__FUNCTION__, new Document([
            '$sequence' => (string) $sequence,
            '$permissions' => [
                Permission::read(Role::any()),
            ],
        ]));

        $this->assertSame((string) $sequence, $document->getSequence());

        $document = $database->getDocument(__FUNCTION__, $document->getId());
        $this->assertSame((string) $sequence, $document->getSequence());

        $document = $database->findOne(__FUNCTION__, [Query::equal('$sequence', [(string) $sequence])]);
        $this->assertSame((string) $sequence, $document->getSequence());

        if ($database->getIdAttributeType() === ColumnType::Integer) {
            $document = $database->findOne(__FUNCTION__, [Query::equal('$sequence', [$sequence])]);
            $this->assertSame((string) $sequence, $document->getSequence());
        }
    }

    public function testCreateDocument(): void
    {
        $document = $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $sequence = '1000000';
        if ($database->getIdAttributeType() === ColumnType::Uuid7) {
            $sequence = '01890dd5-7331-7f3a-9c1b-123456789abc';
        }

        $this->assertNotEmpty($document->getId());
        $this->assertIsString($document->getAttribute('string'));
        $this->assertEquals('text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
        $this->assertIsInt($document->getAttribute('integer_signed'));
        $this->assertEquals(-Database::MAX_INT, $document->getAttribute('integer_signed'));
        $this->assertIsInt($document->getAttribute('integer_unsigned'));
        $this->assertEquals(Database::MAX_INT, $document->getAttribute('integer_unsigned'));
        $this->assertIsInt($document->getAttribute('bigint_signed'));
        $this->assertEquals(-Database::MAX_BIG_INT, $document->getAttribute('bigint_signed'));
        $this->assertIsInt($document->getAttribute('bigint_unsigned'));
        $this->assertEquals(Database::MAX_BIG_INT, $document->getAttribute('bigint_unsigned'));
        $this->assertIsFloat($document->getAttribute('float_signed'));
        $this->assertEquals(-5.55, $document->getAttribute('float_signed'));
        $this->assertIsFloat($document->getAttribute('float_unsigned'));
        $this->assertEquals(5.55, $document->getAttribute('float_unsigned'));
        $this->assertIsBool($document->getAttribute('boolean'));
        $this->assertEquals(true, $document->getAttribute('boolean'));
        $this->assertIsArray($document->getAttribute('colors'));
        $this->assertEquals(['pink', 'green', 'blue'], $document->getAttribute('colors'));
        $this->assertEquals([], $document->getAttribute('empty'));
        $this->assertEquals('Works', $document->getAttribute('with-dash'));
        $this->assertIsString($document->getAttribute('id'));
        $this->assertEquals($sequence, $document->getAttribute('id'));

        $sequence = '56000';
        if ($database->getIdAttributeType() === ColumnType::Uuid7) {
            $sequence = '01890dd5-7331-7f3a-9c1b-123456789def';
        }

        // Test create document with manual internal id
        $manualIdDocument = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$id' => '56000',
            '$sequence' => $sequence,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::read(Role::user(Id::custom('1'))),
                Permission::read(Role::user(Id::custom('2'))),
                Permission::create(Role::any()),
                Permission::create(Role::user(Id::custom('1x'))),
                Permission::create(Role::user(Id::custom('2x'))),
                Permission::update(Role::any()),
                Permission::update(Role::user(Id::custom('1x'))),
                Permission::update(Role::user(Id::custom('2x'))),
                Permission::delete(Role::any()),
                Permission::delete(Role::user(Id::custom('1x'))),
                Permission::delete(Role::user(Id::custom('2x'))),
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -5.55,
            'float_unsigned' => 5.55,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
            'empty' => [],
            'with-dash' => 'Works',
        ]));

        $this->assertEquals($sequence, $manualIdDocument->getSequence());
        $this->assertNotEmpty($manualIdDocument->getId());
        $this->assertIsString($manualIdDocument->getAttribute('string'));
        $this->assertEquals('text📝', $manualIdDocument->getAttribute('string')); // Also makes sure an emoji is working
        $this->assertIsInt($manualIdDocument->getAttribute('integer_signed'));
        $this->assertEquals(-Database::MAX_INT, $manualIdDocument->getAttribute('integer_signed'));
        $this->assertIsInt($manualIdDocument->getAttribute('integer_unsigned'));
        $this->assertEquals(Database::MAX_INT, $manualIdDocument->getAttribute('integer_unsigned'));
        $this->assertIsInt($manualIdDocument->getAttribute('bigint_signed'));
        $this->assertEquals(-Database::MAX_BIG_INT, $manualIdDocument->getAttribute('bigint_signed'));
        $this->assertIsInt($manualIdDocument->getAttribute('bigint_unsigned'));
        $this->assertEquals(Database::MAX_BIG_INT, $manualIdDocument->getAttribute('bigint_unsigned'));
        $this->assertIsFloat($manualIdDocument->getAttribute('float_signed'));
        $this->assertEquals(-5.55, $manualIdDocument->getAttribute('float_signed'));
        $this->assertIsFloat($manualIdDocument->getAttribute('float_unsigned'));
        $this->assertEquals(5.55, $manualIdDocument->getAttribute('float_unsigned'));
        $this->assertIsBool($manualIdDocument->getAttribute('boolean'));
        $this->assertEquals(true, $manualIdDocument->getAttribute('boolean'));
        $this->assertIsArray($manualIdDocument->getAttribute('colors'));
        $this->assertEquals(['pink', 'green', 'blue'], $manualIdDocument->getAttribute('colors'));
        $this->assertEquals([], $manualIdDocument->getAttribute('empty'));
        $this->assertEquals('Works', $manualIdDocument->getAttribute('with-dash'));
        $this->assertEquals(null, $manualIdDocument->getAttribute('id'));

        $manualIdDocument = $database->getDocument($this->getDocumentsCollection(), '56000');

        $this->assertEquals($sequence, $manualIdDocument->getSequence());
        $this->assertNotEmpty($manualIdDocument->getId());
        $this->assertIsString($manualIdDocument->getAttribute('string'));
        $this->assertEquals('text📝', $manualIdDocument->getAttribute('string')); // Also makes sure an emoji is working
        $this->assertIsInt($manualIdDocument->getAttribute('integer_signed'));
        $this->assertEquals(-Database::MAX_INT, $manualIdDocument->getAttribute('integer_signed'));
        $this->assertIsInt($manualIdDocument->getAttribute('integer_unsigned'));
        $this->assertEquals(Database::MAX_INT, $manualIdDocument->getAttribute('integer_unsigned'));
        $this->assertIsInt($manualIdDocument->getAttribute('bigint_signed'));
        $this->assertEquals(-Database::MAX_BIG_INT, $manualIdDocument->getAttribute('bigint_signed'));
        $this->assertIsInt($manualIdDocument->getAttribute('bigint_unsigned'));
        $this->assertEquals(Database::MAX_BIG_INT, $manualIdDocument->getAttribute('bigint_unsigned'));
        $this->assertIsFloat($manualIdDocument->getAttribute('float_signed'));
        $this->assertEquals(-5.55, $manualIdDocument->getAttribute('float_signed'));
        $this->assertIsFloat($manualIdDocument->getAttribute('float_unsigned'));
        $this->assertEquals(5.55, $manualIdDocument->getAttribute('float_unsigned'));
        $this->assertIsBool($manualIdDocument->getAttribute('boolean'));
        $this->assertEquals(true, $manualIdDocument->getAttribute('boolean'));
        $this->assertIsArray($manualIdDocument->getAttribute('colors'));
        $this->assertEquals(['pink', 'green', 'blue'], $manualIdDocument->getAttribute('colors'));
        $this->assertEquals([], $manualIdDocument->getAttribute('empty'));
        $this->assertEquals('Works', $manualIdDocument->getAttribute('with-dash'));

        try {
            $database->createDocument($this->getDocumentsCollection(), new Document([
                'string' => '',
                'integer_signed' => 0,
                'integer_unsigned' => 0,
                'bigint_signed' => 0,
                'bigint_unsigned' => 0,
                'float_signed' => 0,
                'float_unsigned' => -5.55,
                'boolean' => true,
                'colors' => [],
                'empty' => [],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $this->assertTrue($e instanceof StructureException);
                $this->assertStringContainsString('Invalid document structure: Attribute "float_unsigned" has invalid type. Value must be a valid range between 0 and', $e->getMessage());
            }
        }

        try {
            $database->createDocument($this->getDocumentsCollection(), new Document([
                'string' => '',
                'integer_signed' => 0,
                'integer_unsigned' => 0,
                'bigint_signed' => 0,
                'bigint_unsigned' => -10,
                'float_signed' => 0,
                'float_unsigned' => 0,
                'boolean' => true,
                'colors' => [],
                'empty' => [],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $this->assertTrue($e instanceof StructureException);
                $this->assertEquals('Invalid document structure: Attribute "bigint_unsigned" has invalid type. Value must be a valid range between 0 and 9,223,372,036,854,775,807', $e->getMessage());
            }
        }

        try {
            $database->createDocument($this->getDocumentsCollection(), new Document([
                '$sequence' => '0',
                '$permissions' => [],
                'string' => '',
                'integer_signed' => 1,
                'integer_unsigned' => 1,
                'bigint_signed' => 1,
                'bigint_unsigned' => 1,
                'float_signed' => 1,
                'float_unsigned' => 1,
                'boolean' => true,
                'colors' => [],
                'empty' => [],
                'with-dash' => '',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $this->assertTrue($e instanceof StructureException);
                $this->assertEquals('Invalid document structure: Attribute "$sequence" has invalid type. Invalid sequence value', $e->getMessage());
            }
        }

        /**
         * Insert ID attribute with NULL
         */
        $documentIdNull = $database->createDocument($this->getDocumentsCollection(), new Document([
            'id' => null,
            '$permissions' => [Permission::read(Role::any())],
            'string' => '',
            'integer_signed' => 1,
            'integer_unsigned' => 1,
            'bigint_signed' => 1,
            'bigint_unsigned' => 1,
            'float_signed' => 1,
            'float_unsigned' => 1,
            'boolean' => true,
            'colors' => [],
            'empty' => [],
            'with-dash' => '',
        ]));
        $this->assertNotEmpty($documentIdNull->getSequence());
        $this->assertNull($documentIdNull->getAttribute('id'));

        $documentIdNull = $database->getDocument($this->getDocumentsCollection(), $documentIdNull->getId());
        $this->assertNotEmpty($documentIdNull->getId());
        $this->assertNull($documentIdNull->getAttribute('id'));

        $documentIdNull = $database->findOne($this->getDocumentsCollection(), [
            query::isNull('id'),
        ]);
        $this->assertNotEmpty($documentIdNull->getId());
        $this->assertNull($documentIdNull->getAttribute('id'));

        $sequence = '0';
        if ($database->getIdAttributeType() === ColumnType::Uuid7) {
            $sequence = '01890dd5-7331-7f3a-9c1b-123456789abc';
        }

        /**
         * Insert ID attribute with '0'
         */
        $documentId0 = $database->createDocument($this->getDocumentsCollection(), new Document([
            'id' => $sequence,
            '$permissions' => [Permission::read(Role::any())],
            'string' => '',
            'integer_signed' => 1,
            'integer_unsigned' => 1,
            'bigint_signed' => 1,
            'bigint_unsigned' => 1,
            'float_signed' => 1,
            'float_unsigned' => 1,
            'boolean' => true,
            'colors' => [],
            'empty' => [],
            'with-dash' => '',
        ]));
        $this->assertNotEmpty($documentId0->getSequence());

        $this->assertIsString($documentId0->getAttribute('id'));
        $this->assertEquals($sequence, $documentId0->getAttribute('id'));

        $documentId0 = $database->getDocument($this->getDocumentsCollection(), $documentId0->getId());
        $this->assertNotEmpty($documentId0->getSequence());
        $this->assertIsString($documentId0->getAttribute('id'));
        $this->assertEquals($sequence, $documentId0->getAttribute('id'));

        $documentId0 = $database->findOne($this->getDocumentsCollection(), [
            query::equal('id', [$sequence]),
        ]);
        $this->assertNotEmpty($documentId0->getSequence());
        $this->assertIsString($documentId0->getAttribute('id'));
        $this->assertEquals($sequence, $documentId0->getAttribute('id'));
    }

    public function testCreateDocuments(): void
    {
        $count = 3;
        $collection = 'testCreateDocuments';

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: $collection));

        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128, required: true))->key);
        $this->assertSame('integer', $database->createAttribute($collection, Attribute::integer(key: 'integer', required: true))->key);
        $this->assertSame('bigint', $database->createAttribute($collection, Attribute::integer(key: 'bigint', width: IntegerWidth::Bits64, required: true))->key);

        // Create an array of documents with random attributes. Don't use the createDocument function
        $documents = [];

        for ($i = 0; $i < $count; $i++) {
            $documents[] = new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'string' => 'text📝',
                'integer' => 5,
                'bigint' => Database::MAX_BIG_INT,
            ]);
        }

        $results = [];

        $count = $database->createDocuments($collection, $documents, 3, onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals($count, \count($results));

        foreach ($results as $document) {
            $this->assertNotEmpty($document->getId());
            $this->assertIsString($document->getAttribute('string'));
            $this->assertEquals('text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
            $this->assertIsInt($document->getAttribute('integer'));
            $this->assertEquals(5, $document->getAttribute('integer'));
            $this->assertIsInt($document->getAttribute('bigint'));
            $this->assertEquals(9223372036854775807, $document->getAttribute('bigint'));

            // The insert does not return the sequence for the rows it wrote, so it is looked
            // up afterwards. $onNext is the only way these documents reach the caller.
            $this->assertNotEmpty($document->getSequence());
            $this->assertEquals(
                $database->getDocument($collection, $document->getId())->getSequence(),
                $document->getSequence()
            );
        }

        $documents = $database->find($collection, [
            Query::orderAsc(),
        ]);

        $this->assertEquals($count, \count($documents));

        foreach ($documents as $document) {
            $this->assertNotEmpty($document->getId());
            $this->assertIsString($document->getAttribute('string'));
            $this->assertEquals('text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
            $this->assertIsInt($document->getAttribute('integer'));
            $this->assertEquals(5, $document->getAttribute('integer'));
            $this->assertIsInt($document->getAttribute('bigint'));
            $this->assertEquals(9223372036854775807, $document->getAttribute('bigint'));
        }
    }

    public function testCacheEmptyDocument(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        // The Redis adapter runs with a no-op cache (reads hit Redis directly),
        // so there is no cache layer to inspect.
        if (!$database->getAdapter()->supports(Capability::Caching)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'cacheEmpty';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
        ], documentSecurity: false));
        $this->assertSame('name', $database->createAttribute($collection, Attribute::string(key: 'name', size: 128))->key);

        $ghost = fn () => $this->assertTrue($database->getDocument($collection, 'ghost')->isEmpty());
        $ghost();
        $this->assertReadServedFromCache($database, $ghost, 'A repeated read of a missing id must be served from the cache');

        $database->createDocument($collection, new Document([
            '$id' => 'ghost',
            '$permissions' => [Permission::read(Role::any())],
            'name' => 'real',
        ]));

        $document = $database->getDocument($collection, 'ghost');
        $this->assertFalse($document->isEmpty(), 'Creating the id must retire its cached absence');
        $this->assertEquals('real', $document->getAttribute('name'));

        $batch = fn () => $this->assertTrue($database->getDocument($collection, 'batch')->isEmpty());
        $batch();
        $this->assertReadServedFromCache($database, $batch, 'A repeated read of a missing id must be served from the cache');

        $database->createDocuments($collection, [
            new Document([
                '$id' => 'batch',
                '$permissions' => [Permission::read(Role::any())],
                'name' => 'batched',
            ]),
        ]);

        $this->assertEquals('batched', $database->getDocument($collection, 'batch')->getAttribute('name'), 'A batch create must retire the cached absence of its ids');

        $this->assertTrue($database->getDocument($collection, 'phantom', forUpdate: true)->isEmpty());
        $this->assertReadReachesAdapter(
            $database,
            fn () => $this->assertTrue($database->getDocument($collection, 'phantom')->isEmpty()),
            'A locking read must not cache what it read',
        );
    }

    public function testCacheEmptyDocumentSelect(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        // The Redis adapter runs with a no-op cache (reads hit Redis directly),
        // so there is no cache layer to inspect.
        if (!$database->getAdapter()->supports(Capability::Caching)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'cacheEmptySelect';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
        ], documentSecurity: false));

        $this->assertSame('name', $database->createAttribute($collection, Attribute::string(key: 'name', size: 128))->key);

        $projected = fn () => $this->assertTrue($database->getDocument($collection, 'ghost', [Query::select(['name'])])->isEmpty());
        $plain = fn () => $this->assertTrue($database->getDocument($collection, 'ghost')->isEmpty());

        $projected();
        $this->assertReadServedFromCache($database, $projected, 'A repeated projected read of a missing id must be served from the cache');
        $this->assertReadReachesAdapter($database, $plain, 'A projected read must not answer a read without the projection');
        $this->assertReadServedFromCache($database, $plain, 'A repeated read of a missing id must be served from the cache');

        $database->createDocument($collection, new Document([
            '$id' => 'ghost',
            '$permissions' => [Permission::read(Role::any())],
            'name' => 'real',
        ]));

        $this->assertEquals('real', $database->getDocument($collection, 'ghost')->getAttribute('name'));
        $this->assertEquals('real', $database->getDocument($collection, 'ghost', [Query::select(['name'])])->getAttribute('name'));
    }

    public function testCacheEmptyGetCollection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        // The Redis adapter runs with a no-op cache (reads hit Redis directly),
        // so there is no cache layer to inspect.
        if (!$database->getAdapter()->supports(Capability::Caching)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collectionId = 'cacheEmptyCollection';

        $missing = fn () => $this->assertNull($database->findCollection($collectionId));
        $missing();
        $this->assertReadServedFromCache($database, $missing, 'A missing collection must be cached as absent like any other document');

        $collection = $database->createCollection(Collection::create(id: $collectionId, permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
        ], documentSecurity: false));
        $this->assertFalse($collection->isEmpty());

        $fetched = $database->findCollection($collectionId);
        $this->assertNotNull($fetched, 'createCollection() must retire the cached absence of its definition');
        $this->assertEquals($collectionId, $fetched->getId());

        // A lingering "not found" would make createCollection's own existence check pass.
        try {
            $database->createCollection(Collection::create(id: $collectionId));
            $this->fail('Expected DuplicateException when recreating an existing collection');
        } catch (DuplicateException) {
            // expected
        }
    }

    public function testCacheEmptyDocumentSecurity(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $auth = $database->getAuthorization();
        // The Redis adapter runs with a no-op cache (reads hit Redis directly),
        // so there is no cache layer to inspect.
        if (!$database->getAdapter()->supports(Capability::Caching)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'cacheEmptyDocSecurity';

        $auth->skip(function () use ($database, $collection) {
            $database->createCollection(Collection::create(id: $collection));
            $this->assertSame('name', $database->createAttribute($collection, Attribute::string(key: 'name', size: 128))->key);
            $database->createDocument($collection, new Document([
                '$id' => 'secret',
                '$permissions' => [
                    Permission::read(Role::user('userA')),
                ],
                'name' => 'classified',
            ]));
        });

        try {
            $auth->cleanRoles();
            $auth->addRole(Role::user('userB')->toString());

            $secret = fn () => $this->assertTrue($database->getDocument($collection, 'secret')->isEmpty());
            $secret();
            $this->assertReadReachesAdapter($database, $secret, 'A permission-denied read of an existing document must not be cached as absent');

            $auth->cleanRoles();
            $auth->addRole(Role::user('userA')->toString());

            $document = $database->getDocument($collection, 'secret');
            $this->assertFalse($document->isEmpty());
            $this->assertEquals('classified', $document->getAttribute('name'));

            $ghost = fn () => $this->assertTrue($database->getDocument($collection, 'ghost')->isEmpty());
            $ghost();
            $this->assertReadServedFromCache($database, $ghost, 'A missing id is cached as absent under document security too');
        } finally {
            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
        }
    }

    public function testCreateDocumentsWithAutoIncrement(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));

        $this->assertSame('string', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'string', size: 128, required: true))->key);

        /** @var array<Document> $documents */
        $documents = [];
        $offset = 1000000;
        for ($i = $offset; $i <= ($offset + 10); $i++) {
            $sequence = (string) $i;
            if ($database->getIdAttributeType() === ColumnType::Uuid7) {
                // Replace last 6 digits with $i to make it unique
                $suffix = str_pad(substr((string) $i, -6), 6, '0', STR_PAD_LEFT);
                $sequence = '01890dd5-7331-7f3a-9c1b-123456'.$suffix;
            }

            $hash[$i] = $sequence;

            $documents[] = new Document([
                '$sequence' => $sequence,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'string' => 'text',
            ]);
        }

        $count = $database->createDocuments(__FUNCTION__, $documents, 6);
        $this->assertEquals($count, \count($documents));

        $documents = $database->find(__FUNCTION__, [
            Query::orderAsc(),
        ]);

        foreach ($documents as $index => $document) {
            $this->assertEquals($hash[$index + $offset], $document->getSequence());
            $this->assertNotEmpty($document->getId());
            $this->assertEquals('text', $document->getAttribute('string'));
        }
    }

    public function testCreateDocumentsWithDifferentAttributes(): void
    {
        $collection = 'testDiffAttributes';

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: $collection));

        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128, required: true))->key);
        $this->assertSame('integer', $database->createAttribute($collection, Attribute::integer(key: 'integer'))->key);
        $this->assertSame('bigint', $database->createAttribute($collection, Attribute::integer(key: 'bigint', width: IntegerWidth::Bits64))->key);
        $this->assertSame('string_default', $database->createAttribute($collection, Attribute::string(key: 'string_default', size: 128, default: 'default'))->key);

        $documents = [
            new Document([
                '$id' => 'first',
                'string' => 'text📝',
                'integer' => 5,
                'string_default' => 'not_default',
            ]),
            new Document([
                '$id' => 'second',
                'string' => 'text📝',
            ]),
        ];

        $results = [];
        $count = $database->createDocuments($collection, $documents, onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(2, $count);

        $this->assertEquals('text📝', $results[0]->getAttribute('string'));
        $this->assertEquals(5, $results[0]->getAttribute('integer'));
        $this->assertEquals('not_default', $results[0]->getAttribute('string_default'));
        $this->assertEquals('text📝', $results[1]->getAttribute('string'));
        $this->assertEquals(null, $results[1]->getAttribute('integer'));
        $this->assertEquals('default', $results[1]->getAttribute('string_default'));

        /**
         * Expect fail, mix of sequence and no sequence
         */
        $documents = [
            new Document([
                '$id' => 'third',
                '$sequence' => 'third',
                'string' => 'text📝',
            ]),
            new Document([
                '$id' => 'fourth',
                'string' => 'text📝',
            ]),
        ];

        try {
            $database->createDocuments($collection, $documents);
            $this->fail('Failed to throw exception');
        } catch (DatabaseException $e) {
        }

        $documents = array_reverse($documents);
        try {
            $database->createDocuments($collection, $documents);
            $this->fail('Failed to throw exception');
        } catch (DatabaseException $e) {
        }

        $database->deleteCollection($collection);
    }

    public function testUpsertSequencesOnMixedBatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'upsert_mixed_sequences';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ]));

        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $database->createAttribute($collection, Attribute::string(key: 'name', size: 128, required: true));
        }

        $permissions = [
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ];
        $existingSequences = [];

        foreach (['existing1', 'existing2'] as $id) {
            $created = $database->createDocument($collection, new Document([
                '$id' => $id,
                '$permissions' => $permissions,
                'name' => $id,
            ]));

            $this->assertNotEmpty($created->getSequence());
            $existingSequences[$id] = $created->getSequence();
        }

        $upserted = [];
        $database->upsertDocuments(
            $collection,
            [
                new Document(['$id' => 'existing1', '$permissions' => $permissions, 'name' => 'existing1 updated']),
                new Document(['$id' => 'new1', '$permissions' => $permissions, 'name' => 'new1']),
                new Document(['$id' => 'existing2', '$permissions' => $permissions, 'name' => 'existing2 updated']),
                new Document(['$id' => 'new2', '$permissions' => $permissions, 'name' => 'new2']),
            ],
            onNext: function (Document $document) use (&$upserted): void {
                $upserted[$document->getId()] = $document->getSequence();
            },
        );

        $this->assertCount(4, $upserted);

        foreach (['existing1', 'existing2', 'new1', 'new2'] as $id) {
            $this->assertNotEmpty($upserted[$id], "No sequence returned for {$id}");
            $this->assertSame(
                $database->getDocument($collection, $id)->getSequence(),
                $upserted[$id],
                "Wrong sequence returned for {$id}",
            );
        }

        $this->assertSame($existingSequences['existing1'], $upserted['existing1']);
        $this->assertSame($existingSequences['existing2'], $upserted['existing2']);

        $database->deleteCollection($collection);
    }

    public function testUpsertDocuments(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'string', size: 128, required: true));
        $database->createAttribute(__FUNCTION__, Attribute::integer(key: 'integer', required: true));
        $database->createAttribute(__FUNCTION__, Attribute::integer(key: 'bigint', width: IntegerWidth::Bits64, required: true));

        $documents = [
            new Document([
                '$id' => 'first',
                'string' => 'text📝',
                'integer' => 5,
                'bigint' => Database::MAX_BIG_INT,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ]),
            new Document([
                '$id' => 'second',
                'string' => 'text📝',
                'integer' => 5,
                'bigint' => Database::MAX_BIG_INT,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ]),
        ];

        $results = [];
        $count = $database->upsertDocuments(
            __FUNCTION__,
            $documents,
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->assertEquals(2, $count);

        $createdAt = [];
        foreach ($results as $index => $document) {
            $createdAt[$index] = $document->getCreatedAt();
            $this->assertNotEmpty($document->getId());
            $this->assertNotEmpty($document->getSequence());
            $this->assertIsString($document->getAttribute('string'));
            $this->assertEquals('text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
            $this->assertIsInt($document->getAttribute('integer'));
            $this->assertEquals(5, $document->getAttribute('integer'));
            $this->assertIsInt($document->getAttribute('bigint'));
            $this->assertEquals(Database::MAX_BIG_INT, $document->getAttribute('bigint'));
        }

        $documents = $database->find(__FUNCTION__);

        $this->assertEquals(2, count($documents));

        foreach ($documents as $document) {
            $this->assertNotEmpty($document->getId());
            $this->assertIsString($document->getAttribute('string'));
            $this->assertEquals('text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
            $this->assertIsInt($document->getAttribute('integer'));
            $this->assertEquals(5, $document->getAttribute('integer'));
            $this->assertIsInt($document->getAttribute('bigint'));
            $this->assertEquals(Database::MAX_BIG_INT, $document->getAttribute('bigint'));
        }

        $documents[0]->setAttribute('string', 'new text📝');
        $documents[0]->setAttribute('integer', 10);
        $documents[1]->setAttribute('string', 'new text📝');
        $documents[1]->setAttribute('integer', 10);

        $results = [];
        $count = $database->upsertDocuments(__FUNCTION__, $documents, onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(2, $count);

        foreach ($results as $document) {
            $this->assertNotEmpty($document->getId());
            $this->assertNotEmpty($document->getSequence());
            $this->assertIsString($document->getAttribute('string'));
            $this->assertEquals('new text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
            $this->assertIsInt($document->getAttribute('integer'));
            $this->assertEquals(10, $document->getAttribute('integer'));
            $this->assertIsInt($document->getAttribute('bigint'));
            $this->assertEquals(Database::MAX_BIG_INT, $document->getAttribute('bigint'));
        }

        $documents = $database->find(__FUNCTION__);

        $this->assertEquals(2, count($documents));

        foreach ($documents as $index => $document) {
            $this->assertEquals($createdAt[$index], $document->getCreatedAt());
            $this->assertNotEmpty($document->getId());
            $this->assertIsString($document->getAttribute('string'));
            $this->assertEquals('new text📝', $document->getAttribute('string')); // Also makes sure an emoji is working
            $this->assertIsInt($document->getAttribute('integer'));
            $this->assertEquals(10, $document->getAttribute('integer'));
            $this->assertIsInt($document->getAttribute('bigint'));
            $this->assertEquals(Database::MAX_BIG_INT, $document->getAttribute('bigint'));
        }
    }

    public function testTextByteTruncationCreate(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        // Byte-capacity validation relies on attribute metadata, which
        // schemaless adapters don't store, so there is nothing to enforce.
        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));

        // A `text` attribute at its maximum allowed size. On MySQL/MariaDB this
        // maps to a TEXT column, which is limited to 65,535 *bytes*.
        $database->createAttribute(__FUNCTION__, Attribute::text(key: 'text', size: Database::MAX_TEXT_BYTES));

        // The Structure validator caps a TEXT column at its 65,535-byte capacity,
        // measuring the value's actual byte length. A 20,000-char emoji value is
        // 80,000 bytes (4 bytes per char in utf8mb4), so it exceeds the column's
        // byte capacity and must be rejected up front with a clean
        // StructureException, rather than letting the database raise error 1406
        // (data truncation).
        $value = \str_repeat('📝', 20000);
        $this->assertGreaterThan(65535, \strlen($value)); // exceeds the byte capacity

        $document = new Document([
            '$id' => 'first',
            'text' => $value,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        try {
            $database->createDocument(__FUNCTION__, $document);
            $this->fail('Expected StructureException for over-capacity text value');
        } catch (StructureException $e) {
            $this->assertStringContainsString('65535 bytes', $e->getMessage());
        }
    }

    public function testTextByteTruncationValid(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::text(key: 'text', size: Database::MAX_TEXT_BYTES));

        // A value that fills the column's full byte capacity is stored and
        // round-trips intact. 65,535 ASCII chars are exactly 65,535 bytes, so
        // byte-based validation accepts the whole column, where the previous
        // char-based cap would have rejected anything over 16,383 chars.
        $okValue = \str_repeat('a', 65535);

        $document = new Document([
            '$id' => 'first',
            'text' => $okValue,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        $created = $database->createDocument(__FUNCTION__, $document);
        $fetched = $database->getDocument(__FUNCTION__, $created->getId());
        $this->assertEquals($okValue, $fetched->getAttribute('text'));
    }

    public function testTextByteTruncationUpdate(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::text(key: 'text', size: Database::MAX_TEXT_BYTES));

        $document = new Document([
            '$id' => 'first',
            'text' => \str_repeat('a', 16383),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        $created = $database->createDocument(__FUNCTION__, $document);

        // An oversized value is rejected on update, the same as on create.
        $value = \str_repeat('📝', 20000);
        $this->assertGreaterThan(65535, \strlen($value)); // exceeds the byte capacity

        try {
            $database->updateDocument(__FUNCTION__, $created->getId(), $created->setAttribute('text', $value));
            $this->fail('Expected StructureException for over-capacity text value on update');
        } catch (StructureException $e) {
            $this->assertStringContainsString('65535 bytes', $e->getMessage());
        }
    }

    public function testStringByteTruncationCreate(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $attributeSize = 20000;
        $byteCap = $database->profile()->limits->stringEscalatedStorageByteLimit($attributeSize);

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'cursorJson', size: $attributeSize));

        $value = \str_repeat('📝', 20000);
        $this->assertGreaterThan(65535, \strlen($value));

        $document = new Document([
            '$id' => 'first',
            'cursorJson' => $value,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        if ($byteCap !== null) {
            try {
                $database->createDocument(__FUNCTION__, $document);
                $this->fail('Expected StructureException for over-capacity string value');
            } catch (StructureException $e) {
                $this->assertStringContainsString((string) $byteCap.' bytes', $e->getMessage());
            }

            return;
        }

        $created = $database->createDocument(__FUNCTION__, $document);
        $this->assertSame($value, $created->getAttribute('cursorJson'));
    }

    public function testStringByteTruncationUpdate(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $attributeSize = 20000;
        $byteCap = $database->profile()->limits->stringEscalatedStorageByteLimit($attributeSize);

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'cursorJson', size: $attributeSize));

        $document = new Document([
            '$id' => 'first',
            'cursorJson' => \str_repeat('a', 16383),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        $created = $database->createDocument(__FUNCTION__, $document);

        $value = \str_repeat('📝', 20000);
        $this->assertGreaterThan(65535, \strlen($value));

        if ($byteCap !== null) {
            try {
                $database->updateDocument(__FUNCTION__, $created->getId(), $created->setAttribute('cursorJson', $value));
                $this->fail('Expected StructureException for over-capacity string value on update');
            } catch (StructureException $e) {
                $this->assertStringContainsString((string) $byteCap.' bytes', $e->getMessage());
            }

            return;
        }

        $updated = $database->updateDocument(__FUNCTION__, $created->getId(), $created->setAttribute('cursorJson', $value));
        $this->assertSame($value, $updated->getAttribute('cursorJson'));
    }

    public function testUpsertDocumentsInc(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'string', size: 128));
        $database->createAttribute(__FUNCTION__, Attribute::integer(key: 'integer'));

        $documents = [
            new Document([
                '$id' => 'first',
                'string' => 'text📝',
                'integer' => 5,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ]),
            new Document([
                '$id' => 'second',
                'string' => 'text📝',
                'integer' => 5,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ]),
        ];

        $database->createDocuments(__FUNCTION__, $documents);

        $documents[0]->setAttribute('integer', 1);
        $documents[1]->setAttribute('integer', 1);

        $database->upsertDocuments(
            collection: __FUNCTION__,
            increase: 'integer',
            documents: $documents
        );

        $documents = $database->find(__FUNCTION__);

        foreach ($documents as $document) {
            $this->assertEquals(6, $document->getAttribute('integer'));
        }

        $documents[0]->setAttribute('integer', -1);
        $documents[1]->setAttribute('integer', -1);

        $database->upsertDocuments(
            collection: __FUNCTION__,
            increase: 'integer',
            documents: $documents
        );

        $documents = $database->find(__FUNCTION__);

        foreach ($documents as $document) {
            $this->assertEquals(5, $document->getAttribute('integer'));
        }
    }

    public function testUpsertDocumentsPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'string', size: 128, required: true));

        $document = new Document([
            '$id' => 'first',
            'string' => 'text📝',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
            ],
        ]);

        $database->upsertDocuments(__FUNCTION__, [$document]);

        try {
            $database->upsertDocuments(__FUNCTION__, [$document->setAttribute('string', 'updated')]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertInstanceOf(AuthorizationException::class, $e);
        }

        $document = new Document([
            '$id' => 'second',
            'string' => 'text📝',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]);

        $database->upsertDocuments(__FUNCTION__, [$document]);

        $results = [];
        $count = $database->upsertDocuments(
            __FUNCTION__,
            [$document->setAttribute('string', 'updated')],
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->assertEquals(1, $count);
        $this->assertEquals('updated', $results[0]->getAttribute('string'));

        $document = new Document([
            '$id' => 'third',
            'string' => 'text📝',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        $database->upsertDocuments(__FUNCTION__, [$document]);

        $newPermissions = [
            Permission::read(Role::any()),
            Permission::update(Role::user('user1')),
            Permission::delete(Role::user('user1')),
        ];

        $results = [];
        $count = $database->upsertDocuments(
            __FUNCTION__,
            [$document->setAttribute('$permissions', $newPermissions)],
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->assertEquals(1, $count);
        $this->assertEquals($newPermissions, $results[0]->getPermissions());

        $document = $database->getDocument(__FUNCTION__, 'third');

        $this->assertEquals($newPermissions, $document->getPermissions());
    }

    public function testUpsertMixedPermissionDelta(): void
    {
        $db = $this->getDatabase();
        if (! ($db->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $db->createCollection(Collection::create(id: __FUNCTION__));
        $db->createAttribute(__FUNCTION__, Attribute::integer(key: 'v', required: true));

        $d1 = $db->createDocument(__FUNCTION__, new Document([
            '$id' => 'a',
            'v' => 0,
            '$permissions' => [
                Permission::update(Role::any()),
            ],
        ]));
        $d2 = $db->createDocument(__FUNCTION__, new Document([
            '$id' => 'b',
            'v' => 0,
            '$permissions' => [
                Permission::update(Role::any()),
            ],
        ]));

        // d1 adds write, d2 removes update
        $d1->setAttribute('$permissions', [
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ]);
        $d2->setAttribute('$permissions', [
            Permission::read(Role::any()),
        ]);

        $db->upsertDocuments(__FUNCTION__, [$d1, $d2]);

        $this->assertEquals([
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], $db->getDocument(__FUNCTION__, 'a')->getPermissions());

        $this->assertEquals([
            Permission::read(Role::any()),
        ], $db->getDocument(__FUNCTION__, 'b')->getPermissions());
    }

    public function testGetDocument(): void
    {
        $document = $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument($this->getDocumentsCollection(), $document->getId());

        $this->assertNotEmpty($document->getId());
        $this->assertIsString($document->getAttribute('string'));
        $this->assertEquals('text📝', $document->getAttribute('string'));
        $this->assertIsInt($document->getAttribute('integer_signed'));
        $this->assertEquals(-Database::MAX_INT, $document->getAttribute('integer_signed'));
        $this->assertIsFloat($document->getAttribute('float_signed'));
        $this->assertEquals(-5.55, $document->getAttribute('float_signed'));
        $this->assertIsFloat($document->getAttribute('float_unsigned'));
        $this->assertEquals(5.55, $document->getAttribute('float_unsigned'));
        $this->assertIsBool($document->getAttribute('boolean'));
        $this->assertEquals(true, $document->getAttribute('boolean'));
        $this->assertIsArray($document->getAttribute('colors'));
        $this->assertEquals(['pink', 'green', 'blue'], $document->getAttribute('colors'));
        $this->assertEquals('Works', $document->getAttribute('with-dash'));
    }

    /**
     * A query parsed from JSON takes an object for its values as readily as a list. Filter read such values by
     * position and raised "Undefined array key 0" before refusing them. Every adapter refuses them as an invalid
     * query, for find() and count(), without a warning.
     */
    public function testFilterValuesThatAreNotAListAreAnInvalidQuery(): void
    {
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();
        $spatial = $adapter->hasFeature(Feature\Spatial::class);
        $vectors = $adapter->supports(Capability::Vectors);
        $collection = 'object_values_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'name', size: 20),
                Attribute::string(key: 'tags', size: 20, array: true),
                Attribute::integer(key: 'rank'),
                ...($spatial ? [Attribute::point(key: 'location')] : []),
                ...($vectors ? [Attribute::vector(key: 'embedding', dimensions: 2)] : []),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $database->createDocument($collection, new Document([
            'name' => 'a',
            'tags' => ['a'],
            'rank' => 1,
            ...($spatial ? ['location' => [1.0, 2.0]] : []),
            ...($vectors ? ['embedding' => [1.0, 0.0]] : []),
            '$permissions' => [Permission::read(Role::any())],
        ]));

        $queries = [
            '{"method":"equal","attribute":"name","values":{"value":"a"}}',
            '{"method":"equal","attribute":"name","values":{"1":"a"}}',
            '{"method":"notEqual","attribute":"name","values":{"value":"a"}}',
            '{"method":"contains","attribute":"tags","values":{"tag":"a"}}',
            '{"method":"lessThan","attribute":"rank","values":{"bound":5}}',
            '{"method":"between","attribute":"rank","values":{"from":0,"to":5}}',
            '{"method":"startsWith","attribute":"name","values":{"prefix":"a"}}',
            '{"method":"exists","attribute":"","values":{"attribute":"name"}}',
        ];
        if ($spatial) {
            $queries[] = '{"method":"intersects","attribute":"location","values":{"type":"Point","coordinates":[1,2]}}';
            $queries[] = '{"method":"distanceLessThan","attribute":"location","values":{"geometry":[[1,2],10,false]}}';
            $queries[] = '{"method":"distanceLessThan","attribute":"location","values":[{"geometry":[1,2],"distance":10,"meters":false}]}';
        }
        if ($vectors) {
            $queries[] = '{"method":"vectorDot","attribute":"embedding","values":{"vector":[1,0]}}';
        }

        foreach ($queries as $json) {
            $query = Query::parse($json);
            foreach (['find' => fn () => $database->find($collection, [$query]), 'count' => fn () => $database->count($collection, [$query])] as $read => $call) {
                try {
                    $call();
                    $this->fail("{$read}() refuses {$json}");
                } catch (QueryException $e) {
                    $this->assertStringStartsWith('Invalid query: ', $e->getMessage(), "{$read}() of {$json}");
                }
            }
        }

        $this->assertCount(1, $database->find($collection, [Query::parse('{"method":"equal","attribute":"name","values":["a"]}')]));

        $database->deleteCollection($collection);
    }

    /**
     * A cursor on a read ordered by an array or spatial attribute reached the engine: the array cursor value failed
     * Query::greaterThan() with a TypeError and MySQL refused a geometry comparison with error 1210, both server
     * errors. Such an order has no value a cursor can compare, so the cursor is refused as an invalid query on every
     * adapter, while the same order without a cursor, and a cursor along a scalar order, keep working.
     */
    public function testCursorAlongAnOrderWithoutComparableValuesIsAnInvalidQuery(): void
    {
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();
        $spatial = $adapter->hasFeature(Feature\Spatial::class);
        $objects = $adapter->supports(Capability::Objects);
        $vectors = $adapter->supports(Capability::Vectors);
        $collection = 'cursor_orders_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::integer(key: 'n', required: true),
                Attribute::string(key: 'sa', size: 20, array: true),
                Attribute::integer(key: 'ia', array: true),
                ...($spatial ? [Attribute::point(key: 'pt'), Attribute::lineString(key: 'ln')] : []),
                ...($objects ? [Attribute::object(key: 'obj')] : []),
                ...($vectors ? [Attribute::vector(key: 'vec', dimensions: 2)] : []),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([1, 2, 3] as $n) {
            $database->createDocument($collection, new Document([
                '$id' => 'row'.$n,
                'n' => $n,
                'sa' => ['s'.$n],
                'ia' => [$n],
                ...($spatial ? ['pt' => [(float) $n, (float) $n], 'ln' => [[0.0, 0.0], [(float) $n, (float) $n]]] : []),
                ...($objects ? ['obj' => ['n' => $n]] : []),
                ...($vectors ? ['vec' => [(float) $n, 1.0]] : []),
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        $cursor = $database->getDocument($collection, 'row1');
        $orders = ['sa', 'ia', ...($spatial ? ['pt', 'ln'] : []), ...($objects ? ['obj'] : []), ...($vectors ? ['vec'] : [])];
        foreach ($orders as $order) {
            $pages = [
                'asc after' => [Query::orderAsc($order), Query::cursorAfter($cursor)],
                'desc after' => [Query::orderDesc($order), Query::cursorAfter($cursor)],
                'asc before' => [Query::orderAsc($order), Query::cursorBefore($cursor)],
                'behind a scalar order' => [Query::orderAsc('n'), Query::orderAsc($order), Query::cursorAfter($cursor)],
            ];
            foreach ($pages as $case => $queries) {
                try {
                    $database->find($collection, $queries);
                    $this->fail("A cursor along {$order}, {$case}, is refused");
                } catch (\Throwable $exception) {
                    $this->assertInstanceOf(QueryException::class, $exception, "{$order}, {$case}: ".$exception::class.': '.$exception->getMessage());
                    $this->assertSame("Cannot page with a cursor along the order of '{$order}': an array, object, spatial or vector attribute has no value a cursor can compare", $exception->getMessage());
                }
            }

            if ($order !== 'vec') {
                $this->assertCount(3, $database->find($collection, [Query::orderAsc($order)]), "an order by {$order} without a cursor");
            }
        }

        $next = $database->find($collection, [Query::orderAsc('n'), Query::cursorAfter($cursor)]);
        $this->assertSame(['row2', 'row3'], \array_map(static fn (Document $document): string => $document->getId(), $next));

        $database->deleteCollection($collection);
    }

    public function testFind(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->createDocument($this->getMoviesCollection(), new Document(['$id' => ['id_as_array']]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertEquals('$id must be of type string', $e->getMessage());
            $this->assertInstanceOf(StructureException::class, $e);
        }
    }

    public function testFindCheckInteger(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Query with dash attribute
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('with-dash', ['Works']),
        ]);

        $this->assertEquals(2, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('with-dash', ['Works2', 'Works3']),
        ]);

        $this->assertEquals(4, count($documents));

        /**
         * Check an Integer condition
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('year', [2019]),
        ]);

        $this->assertEquals(2, count($documents));
        $this->assertEquals('Frozen II', $documents[0]['name']);
        $this->assertEquals('Captain Marvel', $documents[1]['name']);
    }

    public function testFindBoolean(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Boolean condition
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('active', [true]),
        ]);

        $this->assertEquals(4, count($documents));
    }

    public function testFindFloat(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Float condition
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::lessThan('price', 26.00),
            Query::greaterThan('price', 25.98),
        ]);

        $this->assertEquals(1, count($documents));
    }

    public function testFindContains(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $this->initMoviesFixture();

        $documents = $database->find($this->getMoviesCollection(), [
            new Query(Method::Contains, 'genres', ['comics']),
        ]);

        $this->assertEquals(2, count($documents));

        /**
         * Array contains OR condition
         */
        $documents = $database->find($this->getMoviesCollection(), [
            new Query(Method::Contains, 'genres', ['comics', 'kids']),
        ]);

        $this->assertEquals(4, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            new Query(Method::Contains, 'genres', ['non-existent']),
        ]);

        $this->assertEquals(0, count($documents));

        try {
            $database->find($this->getMoviesCollection(), [
                new Query(Method::Contains, 'price', [10.5]),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertEquals('Invalid query: Cannot query contains on attribute "price" because it is not an array, string, or object.', $e->getMessage());
            $this->assertTrue($e instanceof DatabaseException);
        }
    }

    public function testFindFulltext(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Fulltext search
         */
        if ($this->getDatabase()->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->assertSame('name', $database->createIndex($this->getMoviesCollection(), Index::fulltext(key: 'name', attributes: ['name']))->key);

            $documents = $database->find($this->getMoviesCollection(), [
                Query::search('name', 'captain'),
            ]);

            $this->assertEquals(2, count($documents));

            /**
             * Fulltext search (wildcard)
             */

            // TODO: Looks like the MongoDB implementation is a bit more complex, skipping that for now.
            // TODO: I think this needs a changes? how do we distinguish between regular full text and wildcard?

            if ($this->getDatabase()->getAdapter()->supports(Capability::IndexFulltextWildcard)) {
                $documents = $database->find($this->getMoviesCollection(), [
                    Query::search('name', 'cap'),
                ]);

                $this->assertEquals(2, count($documents));
            }
        }

        $this->assertEquals(true, true); // Test must do an assertion
    }

    public function testFindFulltextSpecialChars(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'full_text';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::update(Role::users()),
        ]));

        $this->assertSame('ft', $database->createAttribute($collection, Attribute::string(key: 'ft', size: 128, required: true))->key);
        $this->assertSame('ft-index', $database->createIndex($collection, Index::fulltext(key: 'ft-index', attributes: ['ft']))->key);

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'ft' => 'Alf: chapter_4@nasa.com',
        ]));

        $documents = $database->find($collection, [
            Query::search('ft', 'chapter_4'),
        ]);
        $this->assertEquals(1, count($documents));

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'ft' => 'al@ba.io +-*)(<>~',
        ]));

        $documents = $database->find($collection, [
            Query::search('ft', 'al@ba.io'), // tokenized as: al ba io*
        ]);

        if ($database->getAdapter()->supports(Capability::IndexFulltextWildcard)) {
            $this->assertEquals(0, count($documents));
        } else {
            $this->assertEquals(1, count($documents));
        }

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'ft' => 'donald duck',
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'ft' => 'donald trump',
        ]));

        $documents = $database->find($collection, [
            Query::search('ft', 'donald trump'),
            Query::orderAsc('ft'),
        ]);
        $this->assertEquals(2, count($documents));

        $documents = $database->find($collection, [
            Query::search('ft', '"donald trump"'), // Exact match
        ]);

        $this->assertEquals(1, count($documents));
    }

    /**
     * Regression: accented characters and non-operator special chars
     * previously caused SQLSTATE[42000] syntax error in FTS BOOLEAN MODE.
     *
     * @see https://appwrite.sentry.io/issues/5628237003
     */
    public function testFindFulltextAccentedAndSpecialChars(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'full_text_unicode';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::update(Role::users()),
        ]));

        $this->assertSame('nombre', $database->createAttribute($collection, Attribute::string(key: 'nombre', size: 128, required: true))->key);
        $this->assertSame('nombre-ft', $database->createIndex($collection, Index::fulltext(key: 'nombre-ft', attributes: ['nombre']))->key);

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'nombre' => 'Luis García'
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'nombre' => 'Álvaro Yair Cuéllar'
        ]));

        $database->createDocument($collection, new Document([
            '$permissions' => [Permission::read(Role::any())],
            'nombre' => 'Fernando naïve über'
        ]));

        /**
         * Accented characters must not cause FTS parser errors
         */
        $documents = $database->find($collection, [
            Query::search('nombre', 'García'),
        ]);
        $this->assertGreaterThanOrEqual(1, count($documents));

        $documents = $database->find($collection, [
            Query::search('nombre', 'Álvaro'),
        ]);
        $this->assertGreaterThanOrEqual(1, count($documents));

        $documents = $database->find($collection, [
            Query::search('nombre', 'Cuéllar'),
        ]);
        $this->assertGreaterThanOrEqual(1, count($documents));

        /**
         * Non-operator special chars (! . #) were not stripped by old code,
         * producing values like "!!!...###*" that crash MySQL's FTS parser.
         */
        $documents = $database->find($collection, [
            Query::search('nombre', '!!!...###'),
        ]);
        $this->assertEquals(0, count($documents));

        $documents = $database->find($collection, [
            Query::search('nombre', '$$$%%%^^^'),
        ]);
        $this->assertEquals(0, count($documents));

        /**
         * FTS operator-only input also must not error
         */
        $documents = $database->find($collection, [
            Query::search('nombre', '+-*@<>~'),
        ]);
        $this->assertEquals(0, count($documents));

        /**
         * Mixed special chars + accented word should still find results
         */
        $documents = $database->find($collection, [
            Query::search('nombre', '@García!'),
        ]);
        $this->assertGreaterThanOrEqual(1, count($documents));
    }

    public function testFindFulltextSeparatorsSplitWords(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'full_text_separators';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ]));

        $this->assertSame('text', $database->createAttribute($collection, Attribute::string(key: 'text', size: 128, required: true))->key);
        $this->assertSame('text-ft', $database->createIndex($collection, Index::fulltext(key: 'text-ft', attributes: ['text']))->key);

        $texts = [
            'lunar' => 'lunar',
            'solar' => 'solar',
            'space' => 'lunar solar',
            'slash' => 'lunar/solar',
            'comma' => 'lunar,solar',
            'underscore' => 'lunar_solar',
            'comet' => 'comet',
            'orbit' => 'orbit',
        ];
        foreach ($texts as $id => $text) {
            $database->createDocument($collection, new Document([
                '$id' => $id,
                '$permissions' => [Permission::read(Role::any())],
                'text' => $text,
            ]));
        }

        $eitherWord = ['comma', 'lunar', 'slash', 'solar', 'space'];

        foreach (['lunar/solar', 'lunar,solar'] as $term) {
            $found = $this->searchedIds($database, $collection, $term);

            foreach ($eitherWord as $id) {
                $this->assertContains($id, $found, "search('{$term}') finds the document '{$texts[$id]}'");
            }
            $this->assertNotContains('comet', $found, "search('{$term}')");
            $this->assertSame($this->searchedIds($database, $collection, 'lunar solar'), $found, "search('{$term}') searches the words as 'lunar solar' does");
        }

        $found = $this->searchedIds($database, $collection, 'comet, lunar/solar');
        foreach (['comet', ...$eitherWord] as $id) {
            $this->assertContains($id, $found, "search('comet, lunar/solar') finds the document '{$texts[$id]}'");
        }
        $this->assertNotContains('orbit', $found);
        $this->assertSame($this->searchedIds($database, $collection, 'comet lunar solar'), $found);

        $found = $this->searchedIds($database, $collection, 'lunar_solar');
        $this->assertContains('underscore', $found);
        $this->assertNotContains('comet', $found);
    }

    public function testContainsAllOnAStringMatchesAnyWholeValueAs7xDid(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();

        if ($adapter instanceof SQLite || $adapter instanceof Memory || $adapter instanceof Redis) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'contains_all_string';

        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ]));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 64, required: true));

        foreach (['lower' => 'alpha', 'longer' => 'alphabet', 'other' => 'beta', 'unrelated' => 'gamma'] as $id => $name) {
            $database->createDocument($collection, new Document([
                '$id' => $id,
                '$permissions' => [Permission::read(Role::any())],
                'name' => $name,
            ]));
        }

        $ids = function (array $values) use ($database, $collection): array {
            $ids = \array_map(
                static fn (Document $document): string => $document->getId(),
                $database->find($collection, [Query::containsAll('name', $values)]),
            );
            \sort($ids);

            return $ids;
        };

        $this->assertSame([], $ids(['lph']));
        $this->assertSame(['lower'], $ids(['alpha']));
        $this->assertSame($adapter instanceof Mongo ? [] : ['lower', 'other'], $ids(['alpha', 'beta']));
    }

    public function testFindFulltextExactTermMatchesTheAdjacentPhraseOnEveryEngine(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = $this->createPhraseSearchCollection($database, 'full_text_exact_phrase');

        $this->assertSame(['phrase', 'sentence'], $this->searchedIds($database, $collection, '"donald trump"'));

        if ($database->getAdapter() instanceof Mongo) {
            return;
        }

        $excluded = \array_map(
            static fn (Document $document): string => $document->getId(),
            $database->find($collection, [Query::notSearch('text', '"donald trump"')]),
        );
        \sort($excluded);
        $this->assertSame(['apart', 'one', 'other', 'reversed'], $excluded);
    }

    public function testFindFulltextWordsWithoutQuotesMatchAnyWordInAnyOrder(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = $this->createPhraseSearchCollection($database, 'full_text_any_word');

        $anyWord = ['apart', 'one', 'phrase', 'reversed', 'sentence'];
        $this->assertSame($anyWord, $this->searchedIds($database, $collection, 'donald trump'));
        $this->assertSame($anyWord, $this->searchedIds($database, $collection, 'trump donald'));
        $this->assertSame($anyWord, $this->searchedIds($database, $collection, 'donald/trump'));
    }

    private function createPhraseSearchCollection(Database $database, string $collection): string
    {
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ]));
        $database->createAttribute($collection, Attribute::string(key: 'text', size: 128, required: true));
        $database->createIndex($collection, Index::fulltext(key: 'text-ft', attributes: ['text']));

        $texts = [
            'phrase' => 'donald trump',
            'sentence' => 'president donald trump spoke',
            'reversed' => 'trump donald',
            'apart' => 'donald john trump',
            'one' => 'donald duck',
            'other' => 'mickey mouse',
        ];
        foreach ($texts as $id => $text) {
            $database->createDocument($collection, new Document([
                '$id' => $id,
                '$permissions' => [Permission::read(Role::any())],
                'text' => $text,
            ]));
        }

        return $collection;
    }

    /**
     * @return list<string>
     */
    private function searchedIds(Database $database, string $collection, string $term): array
    {
        $ids = \array_map(
            fn (Document $document): string => $document->getId(),
            $database->find($collection, [Query::search('text', $term)]),
        );
        \sort($ids);

        return $ids;
    }

    public function testFindByID(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * $id condition
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('$id', ['frozen']),
        ]);

        $this->assertEquals(1, count($documents));
        $this->assertEquals('Frozen', $documents[0]['name']);
    }

    public function testFindByInternalID(): void
    {
        $sequence = $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test that internal ID queries are handled correctly
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('$sequence', [$sequence]),
        ]);

        $this->assertEquals(1, count($documents));
    }

    public function testOrSingleQuery(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->find($this->getMoviesCollection(), [
                Query::or([
                    Query::equal('active', [true]),
                ]),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertEquals('Invalid query: Or queries require at least two queries', $e->getMessage());
        }
    }

    public function testOrMultipleQueries(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $queries = [
            Query::or([
                Query::equal('active', [true]),
                Query::equal('name', ['Frozen II']),
            ]),
        ];
        $this->assertCount(4, $database->find($this->getMoviesCollection(), $queries));
        $this->assertEquals(4, $database->count($this->getMoviesCollection(), $queries));

        $queries = [
            Query::equal('active', [true]),
            Query::or([
                Query::equal('name', ['Frozen']),
                Query::equal('name', ['Frozen II']),
                Query::equal('director', ['Joe Johnston']),
            ]),
        ];

        $this->assertCount(3, $database->find($this->getMoviesCollection(), $queries));
        $this->assertEquals(3, $database->count($this->getMoviesCollection(), $queries));
    }

    public function testOrNested(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $queries = [
            Query::select(['director']),
            Query::equal('director', ['Joe Johnston']),
            Query::or([
                Query::equal('name', ['Frozen']),
                Query::or([
                    Query::equal('active', [true]),
                    Query::equal('active', [false]),
                ]),
            ]),
        ];

        $documents = $database->find($this->getMoviesCollection(), $queries);
        $this->assertCount(1, $documents);
        $this->assertArrayNotHasKey('name', $documents[0]);

        $count = $database->count($this->getMoviesCollection(), $queries);
        $this->assertEquals(1, $count);
    }

    public function testAndSingleQuery(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->find($this->getMoviesCollection(), [
                Query::and([
                    Query::equal('active', [true]),
                ]),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertEquals('Invalid query: And queries require at least two queries', $e->getMessage());
        }
    }

    public function testAndMultipleQueries(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $queries = [
            Query::and([
                Query::equal('active', [true]),
                Query::equal('name', ['Frozen II']),
            ]),
        ];
        $this->assertCount(1, $database->find($this->getMoviesCollection(), $queries));
        $this->assertEquals(1, $database->count($this->getMoviesCollection(), $queries));
    }

    public function testAndNested(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $queries = [
            Query::or([
                Query::equal('active', [false]),
                Query::and([
                    Query::equal('active', [true]),
                    Query::equal('name', ['Frozen']),
                ]),
            ]),
        ];

        $documents = $database->find($this->getMoviesCollection(), $queries);
        $this->assertCount(3, $documents);

        $count = $database->count($this->getMoviesCollection(), $queries);
        $this->assertEquals(3, $count);
    }

    public function testFindNull(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::isNull('nullable'),
        ]);

        $this->assertEquals(5, count($documents));
    }

    public function testFindNotNull(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::isNotNull('nullable'),
        ]);

        $this->assertEquals(1, count($documents));
    }

    public function testFindStartsWith(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::startsWith('name', 'Work'),
        ]);

        $this->assertEquals(2, count($documents));

        if ($this->getDatabase()->getAdapter() instanceof SQL) {
            $documents = $database->find($this->getMoviesCollection(), [
                Query::startsWith('name', '%ork'),
            ]);
        } else {
            $documents = $database->find($this->getMoviesCollection(), [
                Query::startsWith('name', '.*ork'),
            ]);
        }

        $this->assertEquals(0, count($documents));
    }

    public function testFindStartsWithWords(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::startsWith('name', 'Work in Progress'),
        ]);

        $this->assertEquals(2, count($documents));
    }

    public function testFindEndsWith(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::endsWith('name', 'Marvel'),
        ]);

        $this->assertEquals(1, count($documents));
    }

    public function testFindNotContains(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        // Test notContains with array attributes - should return documents that don't contain specified genres
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notContains('genres', ['comics']),
        ]);

        $this->assertEquals(4, count($documents)); // 6 readable movies (user:x role added earlier) minus 2 with 'comics' genre

        // Test notContains with multiple values (AND logic - exclude documents containing ANY of these)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notContains('genres', ['comics', 'kids']),
        ]);

        $this->assertEquals(2, count($documents)); // Only 'Work in Progress' and 'Work in Progress 2' have neither 'comics' nor 'kids'

        // Test notContains with non-existent genre - should return all readable documents
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notContains('genres', ['non-existent']),
        ]);

        $this->assertEquals(6, count($documents));

        // Test notContains with string attribute (substring search)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notContains('name', ['Captain']),
        ]);
        $this->assertEquals(4, count($documents)); // 6 readable movies minus 2 containing 'Captain'

        // Test notContains combined with other queries (AND logic)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notContains('genres', ['comics']),
            Query::greaterThan('year', 2000),
        ]);
        $this->assertLessThanOrEqual(4, count($documents)); // Subset of readable movies without 'comics' and after 2000

        // Test notContains with case sensitivity
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notContains('genres', ['COMICS']), // Different case
        ]);
        $this->assertEquals(6, count($documents)); // All readable movies since case doesn't match

        // Test error handling for invalid attribute type
        try {
            $database->find($this->getMoviesCollection(), [
                Query::notContains('price', [10.5]),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertEquals('Invalid query: Cannot query notContains on attribute "price" because it is not an array, string, or object.', $e->getMessage());
            $this->assertTrue($e instanceof DatabaseException);
        }
    }

    public function testFindNotSearch(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        // Only test if fulltext search is supported
        if ($this->getDatabase()->getAdapter()->supports(Capability::IndexFulltext)) {
            // Ensure fulltext index exists (may already exist from previous tests)
            try {
                $database->createIndex($this->getMoviesCollection(), Index::fulltext(key: 'name', attributes: ['name']));
            } catch (Throwable $e) {
                // Index may already exist, ignore duplicate error
                if (! str_contains($e->getMessage(), 'already exists')) {
                    throw $e;
                }
            }

            // Test notSearch - should return documents that don't match the search term
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notSearch('name', 'captain'),
            ]);

            $this->assertEquals(4, count($documents)); // 6 readable movies (user:x role added earlier) minus 2 with 'captain' in name

            // Test notSearch with term that doesn't exist - should return all readable documents
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notSearch('name', 'nonexistent'),
            ]);

            $this->assertEquals(6, count($documents));

            // Test notSearch with partial term
            if ($this->getDatabase()->getAdapter()->supports(Capability::IndexFulltextWildcard)) {
                $documents = $database->find($this->getMoviesCollection(), [
                    Query::notSearch('name', 'cap'),
                ]);

                $this->assertEquals(4, count($documents)); // 6 readable movies minus 2 matching 'cap*'
            }

            // Test notSearch with empty string - should return all readable documents
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notSearch('name', ''),
            ]);
            $this->assertEquals(6, count($documents)); // All readable movies since empty search matches nothing

            // Test notSearch combined with other filters
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notSearch('name', 'captain'),
                Query::lessThan('year', 2010),
            ]);
            $this->assertLessThanOrEqual(4, count($documents)); // Subset of non-captain movies before 2010

            // Test notSearch with special characters
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notSearch('name', '@#$%'),
            ]);
            $this->assertEquals(6, count($documents)); // All readable movies since special chars don't match
        }

        $this->assertEquals(true, true); // Test must do an assertion
    }

    public function testFindNotStartsWith(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        // Test notStartsWith - should return documents that don't start with 'Work'
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notStartsWith('name', 'Work'),
        ]);

        $this->assertEquals(4, count($documents)); // All movies except the 2 starting with 'Work'

        // Test notStartsWith with non-existent prefix - should return all documents
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notStartsWith('name', 'NonExistent'),
        ]);

        $this->assertEquals(6, count($documents));

        // Test notStartsWith with wildcard characters (should treat them literally)
        if ($this->getDatabase()->getAdapter() instanceof SQL) {
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notStartsWith('name', '%ork'),
            ]);
        } else {
            $documents = $database->find($this->getMoviesCollection(), [
                Query::notStartsWith('name', '.*ork'),
            ]);
        }

        $this->assertEquals(6, count($documents)); // Should return all since no movie starts with these patterns

        // Test notStartsWith with empty string - should return no documents (all strings start with empty)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notStartsWith('name', ''),
        ]);
        $this->assertEquals(0, count($documents)); // No documents since all strings start with empty string

        // Test notStartsWith with single character
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notStartsWith('name', 'C'),
        ]);
        $this->assertGreaterThanOrEqual(4, count($documents)); // Movies not starting with 'C'

        // Test notStartsWith with case sensitivity (may be case-insensitive depending on DB)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notStartsWith('name', 'work'), // lowercase vs 'Work'
        ]);
        $this->assertGreaterThanOrEqual(4, count($documents)); // May match case-insensitively

        // Test notStartsWith combined with other queries
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notStartsWith('name', 'Work'),
            Query::equal('year', [2006]),
        ]);
        $this->assertLessThanOrEqual(4, count($documents)); // Subset of non-Work movies from 2006
    }

    public function testFindNotEndsWith(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        // Test notEndsWith - should return documents that don't end with 'Marvel'
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', 'Marvel'),
        ]);

        $this->assertEquals(5, count($documents)); // All movies except the 1 ending with 'Marvel'

        // Test notEndsWith with non-existent suffix - should return all documents
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', 'NonExistent'),
        ]);

        $this->assertEquals(6, count($documents));

        // Test notEndsWith with partial suffix
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', 'vel'),
        ]);

        $this->assertEquals(5, count($documents)); // All movies except the 1 ending with 'vel' (from 'Marvel')

        // Test notEndsWith with empty string - should return no documents (all strings end with empty)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', ''),
        ]);
        $this->assertEquals(0, count($documents)); // No documents since all strings end with empty string

        // Test notEndsWith with single character
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', 'l'),
        ]);
        $this->assertGreaterThanOrEqual(5, count($documents)); // Movies not ending with 'l'

        // Test notEndsWith with case sensitivity (may be case-insensitive depending on DB)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', 'marvel'), // lowercase vs 'Marvel'
        ]);
        $this->assertGreaterThanOrEqual(5, count($documents)); // May match case-insensitively

        // Test notEndsWith combined with limit
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEndsWith('name', 'Marvel'),
            Query::limit(3),
        ]);
        $this->assertEquals(3, count($documents)); // Limited to 3 results
        $this->assertLessThanOrEqual(5, count($documents)); // But still excluding Marvel movies
    }

    public function testFindOrderRandom(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::OrderRandom)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Test orderRandom with default limit
        $documents = $database->find($this->getMoviesCollection(), [
            Query::orderRandom(),
            Query::limit(1),
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertNotEmpty($documents[0]['name']); // Ensure we got a valid document

        // Test orderRandom with multiple documents
        $documents = $database->find($this->getMoviesCollection(), [
            Query::orderRandom(),
            Query::limit(3),
        ]);
        $this->assertEquals(3, count($documents));

        // Test that orderRandom returns different results (not guaranteed but highly likely)
        $firstSet = $database->find($this->getMoviesCollection(), [
            Query::orderRandom(),
            Query::limit(3),
        ]);
        $secondSet = $database->find($this->getMoviesCollection(), [
            Query::orderRandom(),
            Query::limit(3),
        ]);

        // Extract IDs for comparison
        $firstIds = array_map(fn ($doc) => $doc['$id'], $firstSet);
        $secondIds = array_map(fn ($doc) => $doc['$id'], $secondSet);

        // While not guaranteed to be different, with 6 movies and selecting 3,
        // the probability of getting the same set in the same order is very low
        // We'll just check that we got valid results
        $this->assertEquals(3, count($firstIds));
        $this->assertEquals(3, count($secondIds));

        // Test orderRandom with more than available documents
        $documents = $database->find($this->getMoviesCollection(), [
            Query::orderRandom(),
            Query::limit(10), // We only have 6 movies
        ]);
        $this->assertLessThanOrEqual(6, count($documents)); // Should return all available documents

        // Test orderRandom with filters
        $documents = $database->find($this->getMoviesCollection(), [
            Query::greaterThan('price', 10),
            Query::orderRandom(),
            Query::limit(2),
        ]);
        $this->assertLessThanOrEqual(2, count($documents));
        foreach ($documents as $document) {
            $this->assertGreaterThan(10, $document['price']);
        }

        // Test orderRandom without explicit limit (should use default)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::orderRandom(),
        ]);
        $this->assertGreaterThan(0, count($documents));
        $this->assertLessThanOrEqual(25, count($documents)); // Default limit is 25
    }

    public function testConcurrentIncrementsOnMongoDBAllLand(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();

        if (! $adapter instanceof Mongo || $database->hasSharedTables() || ! $adapter->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'concurrent_counters';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute($collection, Attribute::integer(key: 'count'));
        $database->createDocument($collection, new Document(['$id' => 'counter', 'count' => 5]));

        $failures = [];
        try {
            \Swoole\Coroutine\run(function () use ($database, $collection, &$failures): void {
                for ($writer = 0; $writer < 8; $writer++) {
                    \Swoole\Coroutine::create(function () use ($database, $collection, &$failures): void {
                        $client = new \Utopia\Mongo\Client($database->getDatabase(), 'mongo', 27017, 'root', 'password', true);
                        $writerDatabase = (new Database(new Mongo($client), new Cache(new NoneCacheAdapter())))
                            ->setAuthorization($database->getAuthorization())
                            ->setDatabase($database->getDatabase())
                            ->setNamespace($database->getNamespace());
                        $writerDatabase->setSchemaless(false);
                        for ($increment = 0; $increment < 10; $increment++) {
                            try {
                                $writerDatabase->increaseDocumentAttribute($collection, 'counter', 'count', 1);
                            } catch (Throwable $error) {
                                $failures[] = $error->getMessage();
                            }
                        }
                    });
                }
            });

            $this->assertSame([], $failures);
            $this->assertSame(85, $database->getDocument($collection, 'counter')->getAttribute('count'));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testAFloatFilterMatchesTheSameRowsInFindCountSumAndDelete(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $this->createFloatCollection($database, 'float_filters');
        $documents = [];
        foreach (['sum' => [0.1 + 0.2, 20], 'zero' => [0.0, 20], 'denormal' => [5e-324, 10]] as $name => [$value, $rows]) {
            for ($i = 0; $i < $rows; $i++) {
                $documents[] = new Document(['$id' => $name.$i, 'f' => $value]);
            }
        }
        $database->createDocuments($collection, $documents);

        $filters = [
            'equal sum' => [[Query::equal('f', [0.1 + 0.2])], 20],
            'equal denormal' => [[Query::equal('f', [5e-324])], 10],
            'equal zero' => [[Query::equal('f', [0.0])], 20],
            'not equal denormal' => [[Query::notEqual('f', 5e-324)], 40],
            'above the short decimal' => [[Query::greaterThan('f', 0.3)], 20],
            'below the long decimal' => [[Query::lessThan('f', 0.1 + 0.2)], 30],
            'between zero and a denormal' => [[Query::greaterThan('f', 0.0), Query::lessThanEqual('f', 5e-324)], 10],
            'between the decimals' => [[Query::between('f', 0.3, 0.1 + 0.2)], 20],
        ];
        foreach ($filters as $name => [$queries, $rows]) {
            $this->assertCount($rows, $database->find($collection, [...$queries, Query::limit(100)]), 'find '.$name);
            $this->assertSame($rows, $database->count($collection, $queries), 'count '.$name);
        }

        $this->assertEqualsWithDelta(20 * (0.1 + 0.2), $database->sum($collection, 'f', [Query::equal('f', [0.1 + 0.2])]), 1e-12);
        $this->assertSame(5e-324 * 10, $database->sum($collection, 'f', [Query::equal('f', [5e-324])]));

        $this->assertSame(10, $database->deleteDocuments($collection, [Query::equal('f', [5e-324])]));
        $this->assertSame(20, $database->count($collection, [Query::equal('f', [0.0])]));
        $this->assertSame(20, $database->count($collection, [Query::equal('f', [0.1 + 0.2])]));
        $this->assertSame(40, $database->count($collection));
    }

    public function testACursorAlongAFloatOrderVisitsEveryRowOnce(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $this->createFloatCollection($database, 'float_cursor');
        $values = [-5e-324, 0.0, 5e-324, 1e-300, 0.3, 0.1 + 0.2, M_PI];
        $documents = [];
        foreach ($values as $rank => $value) {
            for ($copy = 0; $copy < 3; $copy++) {
                $documents[] = new Document(['$id' => 'r'.$rank.'c'.$copy, 'f' => $value]);
            }
        }
        $database->createDocuments($collection, $documents);

        foreach ([1, 2, 4] as $pageSize) {
            foreach ([OrderDirection::Asc, OrderDirection::Desc] as $direction) {
                $order = $direction === OrderDirection::Asc ? Query::orderAsc('f') : Query::orderDesc('f');
                $visited = [];
                $cursor = null;
                for ($page = 0; $page <= \count($documents); $page++) {
                    $queries = [$order, Query::limit($pageSize)];
                    if ($cursor !== null) {
                        $queries[] = Query::cursorAfter($cursor);
                    }
                    $rows = $database->find($collection, $queries);
                    if ($rows === []) {
                        break;
                    }
                    foreach ($rows as $row) {
                        $visited[] = $row->getId();
                    }
                    $cursor = \end($rows);
                }

                $label = $direction->value.' by '.$pageSize;
                $this->assertSame(\count($documents), \count($visited), $label.' visits every row once');
                $this->assertSame(\count($visited), \count(\array_unique($visited)), $label.' repeats no row');
                $ranks = \array_map(static fn (string $id): int => (int) \substr($id, 1, \strpos($id, 'c') - 1), $visited);
                $sorted = $ranks;
                $direction === OrderDirection::Asc ? \sort($sorted) : \rsort($sorted);
                $this->assertSame($sorted, $ranks, $label.' follows the order');
            }
        }
    }

    public function testFloatsKeepEveryDigit(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $this->createFloatCollection($database, 'float_digits');
        $database->createAttribute($collection, Attribute::double(key: 'fa', array: true));

        $values = [
            'sum' => 0.1 + 0.2,
            'pi' => M_PI,
            'seventeen' => 123456789.12345679,
            'small' => 1.2345678901234567e-10,
            'tiny' => 1e-300,
            'normal' => 2.2250738585072014e-308,
            'denormal' => 5e-324,
            'negative denormal' => -5e-324,
            'negative' => -2.5e-20,
            'avogadro' => 6.02214076e23,
            'max' => 1.7976931348623157e308,
            'min' => -1.7976931348623157e308,
        ];
        foreach ($values as $id => $value) {
            $database->createDocument($collection, new Document(['$id' => \str_replace(' ', '_', $id), 'f' => $value, 'fa' => [$value, -$value]]));
        }

        foreach ($values as $id => $value) {
            $id = \str_replace(' ', '_', $id);
            $document = $database->getDocument($collection, $id);
            $this->assertSame($value, $document->getAttribute('f'), $id.' read');
            if ($this->parsesJsonNumbersToWithinAnUlp($database)) {
                $this->assertEqualsWithDelta([$value, -$value], $document->getAttribute('fa'), \abs($value) * PHP_FLOAT_EPSILON, $id.' array read');
            } else {
                $this->assertSame([$value, -$value], $document->getAttribute('fa'), $id.' array read');
            }
            $this->assertSame([$id], $this->floatIds($database, $collection, [Query::equal('f', [$value])]), $id.' equal');
        }

        $database->updateDocument($collection, 'tiny', new Document(['f' => 0.1 + 0.2]));
        $this->assertStoredFloat($database, $collection, 'tiny', 0.1 + 0.2);

        $database->updateDocuments($collection, new Document(['f' => M_PI]), [Query::equal('f', [5e-324])]);
        $this->assertStoredFloat($database, $collection, 'denormal', M_PI);

        $database->createDocuments($collection, [new Document(['$id' => 'bulk', 'f' => 123456789.12345679])]);
        $this->assertStoredFloat($database, $collection, 'bulk', 123456789.12345679);

        $database->increaseDocumentAttribute($collection, 'avogadro', 'f', 0.1);
        $this->assertStoredFloat($database, $collection, 'avogadro', 6.02214076e23 + 0.1);

        $database->createDocument($collection, new Document(['$id' => 'counter', 'f' => 0.0]));
        $database->increaseDocumentAttribute($collection, 'counter', 'f', 0.1 + 0.2);
        $this->assertStoredFloat($database, $collection, 'counter', 0.1 + 0.2);
        $database->decreaseDocumentAttribute($collection, 'counter', 'f', 5e-324);
        $this->assertStoredFloat($database, $collection, 'counter', (0.1 + 0.2) - 5e-324);

        if ($database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $database->upsertDocuments($collection, [new Document(['$id' => 'bulk', 'f' => 5e-324])]);
            $this->assertStoredFloat($database, $collection, 'bulk', 5e-324);
        }

        if ($database->getAdapter()->supports(Capability::Operators)) {
            $database->updateDocument($collection, 'pi', new Document(['f' => Operator::increment(5e-324)]));
            $this->assertStoredFloat($database, $collection, 'pi', M_PI + 5e-324);
            $database->updateDocument($collection, 'small', new Document(['f' => Operator::multiply(0.1 + 0.2)]));
            $this->assertStoredFloat($database, $collection, 'small', 1.2345678901234567e-10 * (0.1 + 0.2));
        }
    }

    public function testANonFiniteFloatIsRefused(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $this->createFloatCollection($database, 'float_non_finite');
        $database->createDocument($collection, new Document(['$id' => 'zero', 'f' => 0.0]));

        $nonFinite = ['infinity' => INF, 'negative infinity' => -INF, 'overflow' => \json_decode('1e400'), 'not a number' => NAN];
        foreach ($nonFinite as $name => $value) {
            foreach ([
                'find equal' => fn () => $database->find($collection, [Query::equal('f', [$value])]),
                'find less than' => fn () => $database->find($collection, [Query::lessThan('f', $value)]),
                'count between' => fn () => $database->count($collection, [Query::between('f', 0, $value)]),
                'sum greater than' => fn () => $database->sum($collection, 'f', [Query::greaterThan('f', $value)]),
                'delete not equal' => fn () => $database->deleteDocuments($collection, [Query::notEqual('f', $value)]),
            ] as $read => $call) {
                try {
                    $call();
                    $this->fail($read.' on '.$name.' was accepted');
                } catch (QueryException) {
                }
            }

            foreach ([
                'create' => fn () => $database->createDocument($collection, new Document(['f' => $value])),
                'update' => fn () => $database->updateDocument($collection, 'zero', new Document(['f' => $value])),
            ] as $write => $call) {
                try {
                    $call();
                    $this->fail($write.' of '.$name.' was accepted');
                } catch (StructureException) {
                }
            }
        }

        $this->assertSame(1, $database->count($collection));
        $this->assertSame(0.0, $database->getDocument($collection, 'zero')->getAttribute('f'));
    }

    private function createFloatCollection(Database $database, string $collection): string
    {
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute($collection, Attribute::double(key: 'f'));

        return $collection;
    }

    /**
     * MySQL, pooled or not, parses a number in a JSON column only to within one unit in the last place.
     */
    private function parsesJsonNumbersToWithinAnUlp(Database $database): bool
    {
        $adapter = $database->getAdapter();
        if ($adapter instanceof MySQL) {
            return true;
        }
        if (! $adapter instanceof Pool) {
            return false;
        }

        $driver = $adapter->getDriver();
        if (! $driver instanceof PDO && ! $driver instanceof DatabasePDO) {
            return false;
        }
        $version = $driver->getAttribute(PDO::ATTR_SERVER_VERSION);

        return $driver->getAttribute(PDO::ATTR_DRIVER_NAME) === 'mysql' && \is_string($version) && ! \str_contains($version, 'MariaDB');
    }

    private function assertStoredFloat(Database $database, string $collection, string $id, float $value): void
    {
        $this->assertSame($value, $database->getDocument($collection, $id)->getAttribute('f'), $id.' read');
        $this->assertContains($id, $this->floatIds($database, $collection, [Query::equal('f', [$value])]), $id.' equal');
    }

    /**
     * @param  list<Query>  $queries
     * @return list<string>
     */
    private function floatIds(Database $database, string $collection, array $queries): array
    {
        $ids = \array_map(static fn (Document $document): string => $document->getId(), $database->find($collection, [...$queries, Query::limit(100)]));
        \sort($ids);

        return $ids;
    }

    public function testFindOrderRandomIgnoresACursorAs7xDid(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::OrderRandom)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $all = $database->find($this->getMoviesCollection(), [Query::limit(100)]);
        $cursor = $all[0];

        $after = $database->find($this->getMoviesCollection(), [Query::orderRandom(), Query::cursorAfter($cursor), Query::limit(100)]);
        $before = $database->find($this->getMoviesCollection(), [Query::orderRandom(), Query::cursorBefore($cursor), Query::limit(100)]);

        $this->assertCount(\count($all), $after);
        $this->assertCount(\count($all), $before);
    }

    public function testSum(): void
    {
        $this->initMoviesFixture();
        /** @var Database $database */
        $database = $this->getDatabase();

        $this->getDatabase()->getAuthorization()->addRole('user:x');

        $sum = $database->sum($this->getMoviesCollection(), 'year', [Query::equal('year', [2019])]);
        $this->assertEquals(2019 + 2019, $sum);
        $sum = $database->sum($this->getMoviesCollection(), 'year');
        $this->assertEquals(2013 + 2019 + 2011 + 2019 + 2025 + 2026, $sum);
        $sum = $database->sum($this->getMoviesCollection(), 'price', [Query::equal('year', [2019])]);
        $this->assertEquals(round(39.50 + 25.99, 2), round($sum, 2));
        $sum = $database->sum($this->getMoviesCollection(), 'price', [Query::equal('year', [2019])]);
        $this->assertEquals(round(39.50 + 25.99, 2), round($sum, 2));

        $sum = $database->sum($this->getMoviesCollection(), 'year', [Query::equal('year', [2019])], 1);
        $this->assertEquals(2019, $sum);

        $this->getDatabase()->getAuthorization()->removeRole('user:x');

        $sum = $database->sum($this->getMoviesCollection(), 'year', [Query::equal('year', [2019])]);
        $this->assertEquals(2019 + 2019, $sum);
        $sum = $database->sum($this->getMoviesCollection(), 'year');
        $this->assertEquals(2013 + 2019 + 2011 + 2019 + 2025, $sum);
        $sum = $database->sum($this->getMoviesCollection(), 'price', [Query::equal('year', [2019])]);
        $this->assertEquals(round(39.50 + 25.99, 2), round($sum, 2));
        $sum = $database->sum($this->getMoviesCollection(), 'price', [Query::equal('year', [2019])]);
        $this->assertEquals(round(39.50 + 25.99, 2), round($sum, 2));

        $this->getDatabase()->getAuthorization()->addRole('user:x');
    }

    /**
     * MariaDB and MySQL sent a double sum that overflowed as `0`, and SQLite, MongoDB and the adapters that sum in
     * PHP answered infinity. A sum past the range of a double is refused on every adapter instead.
     */
    public function testSumOverflowIsRefused(): void
    {
        $database = $this->getDatabase();
        $collection = 'sum_overflow_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'series', size: 20, required: true),
                Attribute::double(key: 'reading', required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([['huge', 1e308], ['huge', 1e308], ['single', 1e308]] as [$series, $reading]) {
            $database->createDocument($collection, new Document([
                'series' => $series,
                'reading' => $reading,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        foreach ([[[], null], [[Query::equal('series', ['huge'])], null], [[Query::equal('series', ['huge'])], 5], [[Query::greaterThan('reading', 0)], null]] as [$queries, $max]) {
            try {
                $database->sum($collection, 'reading', $queries, $max);
                $this->fail('A sum that overflows a double is refused');
            } catch (LimitException) {
                $this->addToAssertionCount(1);
            }
        }

        $this->assertEqualsWithDelta(1e308, $database->sum($collection, 'reading', [Query::equal('series', ['single'])]), 1e293);

        $database->deleteCollection($collection);
    }

    public function testNegativeSumOverflowIsRefused(): void
    {
        $database = $this->getDatabase();
        $collection = 'sum_underflow_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::double(key: 'reading', required: true)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([-1e308, -1e308] as $reading) {
            $database->createDocument($collection, new Document([
                'reading' => $reading,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        foreach ([[[], null], [[], 5], [[Query::lessThan('reading', 0)], null]] as [$queries, $max]) {
            try {
                $database->sum($collection, 'reading', $queries, $max);
                $this->fail('A sum that overflows below the range of a double is refused');
            } catch (LimitException) {
                $this->addToAssertionCount(1);
            }
        }

        $database->deleteCollection($collection);
    }

    /**
     * An integer sum past the range of a 64-bit integer came back as an inexact float, or on Memory and Redis as a
     * wrapped integer. It is refused on every adapter, and one that fits is answered exactly.
     */
    public function testIntegerSumOverflowIsRefused(): void
    {
        $database = $this->getDatabase();
        $collection = 'sum_int_overflow_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'series', size: 20, required: true),
                Attribute::bigInteger(key: 'amount', required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $rows = [
            ['above', PHP_INT_MAX], ['above', PHP_INT_MAX],
            ['below', PHP_INT_MIN], ['below', -1],
            ['top', PHP_INT_MAX - 1], ['top', 1],
            ['bottom', PHP_INT_MIN + 1], ['bottom', -1],
        ];
        foreach ($rows as [$series, $amount]) {
            $database->createDocument($collection, new Document([
                'series' => $series,
                'amount' => $amount,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        foreach ([[[Query::equal('series', ['above'])], null], [[Query::equal('series', ['above'])], 5], [[Query::equal('series', ['below'])], null]] as [$queries, $max]) {
            try {
                $sum = $database->sum($collection, 'amount', $queries, $max);
                $this->fail('An integer sum past the range of a 64-bit integer is refused, got '.\var_export($sum, true));
            } catch (LimitException) {
                $this->addToAssertionCount(1);
            }
        }

        $this->assertSame(PHP_INT_MAX, $database->sum($collection, 'amount', [Query::equal('series', ['top'])]));
        $this->assertSame(PHP_INT_MIN, $database->sum($collection, 'amount', [Query::equal('series', ['bottom'])]));

        $database->deleteCollection($collection);
    }

    public function testUpdateDocument(): void
    {
        $document = $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();
        $document = $database->getDocument($this->getDocumentsCollection(), $document->getId());

        $document
            ->setAttribute('string', 'text📝 updated')
            ->setAttribute('integer_signed', -6)
            ->setAttribute('integer_unsigned', 6)
            ->setAttribute('float_signed', -5.56)
            ->setAttribute('float_unsigned', 5.56)
            ->setAttribute('boolean', false)
            ->setAttribute('colors', 'red', SetType::Append)
            ->setAttribute('with-dash', 'Works');

        $new = $this->getDatabase()->updateDocument($document->getCollection(), $document->getId(), $document);

        $this->assertNotEmpty($new->getId());
        $this->assertIsString($new->getAttribute('string'));
        $this->assertEquals('text📝 updated', $new->getAttribute('string'));
        $this->assertIsInt($new->getAttribute('integer_signed'));
        $this->assertEquals(-6, $new->getAttribute('integer_signed'));
        $this->assertIsInt($new->getAttribute('integer_unsigned'));
        $this->assertEquals(6, $new->getAttribute('integer_unsigned'));
        $this->assertIsFloat($new->getAttribute('float_signed'));
        $this->assertEquals(-5.56, $new->getAttribute('float_signed'));
        $this->assertIsFloat($new->getAttribute('float_unsigned'));
        $this->assertEquals(5.56, $new->getAttribute('float_unsigned'));
        $this->assertIsBool($new->getAttribute('boolean'));
        $this->assertEquals(false, $new->getAttribute('boolean'));
        $this->assertIsArray($new->getAttribute('colors'));
        $this->assertEquals(['pink', 'green', 'blue', 'red'], $new->getAttribute('colors'));
        $this->assertEquals('Works', $new->getAttribute('with-dash'));

        $oldPermissions = $document->getPermissions();

        $new
            ->setAttribute('$permissions', Permission::read(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::create(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::update(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::delete(Role::guests()), SetType::Append);

        $this->getDatabase()->updateDocument($new->getCollection(), $new->getId(), $new);

        $new = $this->getDatabase()->getDocument($new->getCollection(), $new->getId());

        $this->assertContains('guests', $new->getPermissionsByType(PermissionType::Read));
        $this->assertContains('guests', $this->writeRoles($new));
        $this->assertContains('guests', $new->getPermissionsByType(PermissionType::Create));
        $this->assertContains('guests', $new->getPermissionsByType(PermissionType::Update));
        $this->assertContains('guests', $new->getPermissionsByType(PermissionType::Delete));

        $new->setAttribute('$permissions', $oldPermissions);

        $this->getDatabase()->updateDocument($new->getCollection(), $new->getId(), $new);

        $new = $this->getDatabase()->getDocument($new->getCollection(), $new->getId());

        $this->assertNotContains('guests', $new->getPermissionsByType(PermissionType::Read));
        $this->assertNotContains('guests', $this->writeRoles($new));
        $this->assertNotContains('guests', $new->getPermissionsByType(PermissionType::Create));
        $this->assertNotContains('guests', $new->getPermissionsByType(PermissionType::Update));
        $this->assertNotContains('guests', $new->getPermissionsByType(PermissionType::Delete));

        // Test change document ID
        $id = $new->getId();
        $newId = 'new-id';
        $new->setAttribute('$id', $newId);
        $new = $this->getDatabase()->updateDocument($new->getCollection(), $id, $new);
        $this->assertEquals($newId, $new->getId());

        // Reset ID
        $new->setAttribute('$id', $id);
        $new = $this->getDatabase()->updateDocument($new->getCollection(), $newId, $new);
        $this->assertEquals($id, $new->getId());
    }

    public function testDocumentRecreatedWithItsSequenceInAFreshSessionKeepsIt(): void
    {
        $database = $this->getDatabase();
        $collection = 'own_sequence_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'name', size: 20, required: true)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::delete(Role::any())],
        ));

        $document = $database->createDocument($collection, new Document([
            '$id' => 'own',
            'name' => 'first',
            '$permissions' => [Permission::read(Role::any())],
        ]));
        $database->deleteDocument($collection, 'own');

        $adapter = $database->getAdapter();
        if ($adapter instanceof Postgres) {
            $driver = $adapter->getDriver();
            $this->assertInstanceOf(DatabasePDO::class, $driver);
            $driver->exec('DISCARD SEQUENCES');
        }

        $recreated = $database->createDocument($collection, $document);

        $this->assertSame($document->getSequence(), $recreated->getSequence());
        $this->assertSame($document->getSequence(), $database->getDocument($collection, 'own')->getSequence());

        $database->deleteCollection($collection);
    }

    public function testDeleteDocument(): void
    {
        $document = $this->initDocumentsFixture();
        $result = $this->getDatabase()->deleteDocument($document->getCollection(), $document->getId());
        $deleted = $this->getDatabase()->getDocument($document->getCollection(), $document->getId());

        $this->assertEquals(true, $result);
        $this->assertEquals(true, $deleted->isEmpty());

        // Re-create the fixture document so subsequent tests can use it
        $recreated = $this->getDatabase()->createDocument($this->getDocumentsCollection(), $document);
        self::$documentsFixtureDoc = $recreated;
    }

    public function testUpdateDocumentIgnoresCallerSuppliedSequence(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = 'updateDocumentSequenceTargeting';

        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'name', size: 128, required: true)],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            documentSecurity: false,
        ));

        $bystander = $database->createDocument($collection, new Document([
            Document::ID => 'bystander',
            'name' => 'untouched',
        ]));
        $target = $database->createDocument($collection, new Document([
            Document::ID => 'target',
            'name' => 'before',
        ]));

        $this->assertNotEmpty($bystander->getSequence());
        $this->assertNotSame($bystander->getSequence(), $target->getSequence());

        $updated = $database->updateDocument($collection, 'target', new Document([
            Document::SEQUENCE => $bystander->getSequence(),
            'name' => 'after',
        ]));

        $reloadedBystander = $database->getDocument($collection, 'bystander');
        $this->assertSame('untouched', $reloadedBystander->getAttribute('name'));
        $this->assertSame($bystander->getSequence(), $reloadedBystander->getSequence());

        $reloadedTarget = $database->getDocument($collection, 'target');
        $this->assertSame('after', $reloadedTarget->getAttribute('name'));
        $this->assertSame($target->getSequence(), $reloadedTarget->getSequence());

        $this->assertSame('after', $updated->getAttribute('name'));
        $this->assertSame($target->getSequence(), $updated->getSequence());
    }

    public function testUpdateDocuments(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'testUpdateDocuments';
        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'string', size: 100),
            Attribute::integer(key: 'integer', width: IntegerWidth::Bits64),
            Attribute::boolean(key: 'boolean', default: false),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));

        for ($i = 0; $i < 10; $i++) {
            $database->createDocument($collection, new Document([
                '$id' => 'doc'.$i,
                'string' => 'text📝 '.$i,
                'integer' => $i,
                'boolean' => true,
            ]));
        }

        // Test Update half of the documents
        $results = [];
        $count = $database->updateDocuments($collection, new Document([
            'string' => 'text📝 updated',
        ]), [
            Query::greaterThanEqual('integer', 5),
        ], onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(5, $count);

        foreach ($results as $document) {
            $this->assertEquals('text📝 updated', $document->getAttribute('string'));
            $this->assertTrue($document->getAttribute('boolean'));
        }

        $updatedDocuments = $database->find($collection, [
            Query::greaterThanEqual('integer', 5),
        ]);

        $this->assertCount(5, $updatedDocuments);

        foreach ($updatedDocuments as $document) {
            $this->assertEquals('text📝 updated', $document->getAttribute('string'));
            $this->assertGreaterThanOrEqual(5, $document->getAttribute('integer'));
            $this->assertTrue($document->getAttribute('boolean'));
        }

        $controlDocuments = $database->find($collection, [
            Query::lessThan('integer', 5),
        ]);

        $this->assertEquals(count($controlDocuments), 5);

        foreach ($controlDocuments as $document) {
            $this->assertNotEquals('text📝 updated', $document->getAttribute('string'));
        }

        // Test Update all documents
        $this->assertEquals(10, $database->updateDocuments($collection, new Document([
            'string' => 'text📝 updated all',
        ])));

        $updatedDocuments = $database->find($collection);

        $this->assertEquals(count($updatedDocuments), 10);

        foreach ($updatedDocuments as $document) {
            $this->assertEquals('text📝 updated all', $document->getAttribute('string'));
        }

        // TEST: Can't delete documents in the past
        $oneHourAgo = (new \DateTime())->sub(new \DateInterval('PT1H'));

        try {
            $this->getDatabase()->withRequestTimestamp($oneHourAgo, function () use ($collection, $database) {
                $database->updateDocuments($collection, new Document([
                    'string' => 'text📝 updated all',
                ]));
            });
            $this->fail('Failed to throw exception');
        } catch (ConflictException $e) {
            $this->assertEquals('Document was updated after the request timestamp', $e->getMessage());
        }

        // Check collection level permissions
        $database->updateCollection($collection, new CollectionUpdate(permissions: [
            Permission::read(Role::user('asd')),
            Permission::create(Role::user('asd')),
            Permission::update(Role::user('asd')),
            Permission::delete(Role::user('asd')),
        ], documentSecurity: false));

        try {
            $database->updateDocuments($collection, new Document([
                'string' => 'text📝 updated all',
            ]));
            $this->fail('Failed to throw exception');
        } catch (AuthorizationException $e) {
            $this->assertStringStartsWith('Missing "update" permission for role "user:asd".', $e->getMessage());
        }

        // Check document level permissions
        $database->updateCollection($collection, new CollectionUpdate(permissions: [], documentSecurity: true));

        $this->getDatabase()->getAuthorization()->skip(function () use ($collection, $database) {
            $database->updateDocument($collection, 'doc0', new Document([
                'string' => 'text📝 updated all',
                '$permissions' => [
                    Permission::read(Role::user('asd')),
                    Permission::create(Role::user('asd')),
                    Permission::update(Role::user('asd')),
                    Permission::delete(Role::user('asd')),
                ],
            ]));
        });

        $this->getDatabase()->getAuthorization()->addRole(Role::user('asd')->toString());

        $database->updateDocuments($collection, new Document([
            'string' => 'permission text',
        ]));

        $documents = $database->find($collection, [
            Query::equal('string', ['permission text']),
        ]);

        $this->assertCount(1, $documents);

        $this->getDatabase()->getAuthorization()->skip(function () use ($collection, $database) {
            $unmodifiedDocuments = $database->find($collection, [
                Query::equal('string', ['text📝 updated all']),
            ]);

            $this->assertCount(9, $unmodifiedDocuments);
        });

        $this->getDatabase()->getAuthorization()->skip(function () use ($collection, $database) {
            $database->updateDocuments($collection, new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ]));
        });

        // Test we can update more documents than batchSize
        $this->assertEquals(10, $database->updateDocuments($collection, new Document([
            'string' => 'batchSize Test',
        ]), batchSize: 2));

        $documents = $database->find($collection);

        foreach ($documents as $document) {
            $this->assertEquals('batchSize Test', $document->getAttribute('string'));
        }

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
    }

    public function testUpdateDocumentsWithCallbackSupport(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'update_callback';
        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'string', size: 100),
            Attribute::integer(key: 'integer', width: IntegerWidth::Bits64),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));

        for ($i = 0; $i < 10; $i++) {
            $database->createDocument($collection, new Document([
                '$id' => 'doc'.$i,
                'string' => 'text📝 '.$i,
                'integer' => $i,
            ]));
        }
        // Test onNext is throwing the error without the onError
        // a non existent document to test the error thrown
        try {
            $results = [];
            $count = $database->updateDocuments($collection, new Document([
                'string' => 'text📝 updated',
            ]), [
                Query::greaterThanEqual('integer', 100),
            ], onNext: function ($doc) use (&$results) {
                $results[] = $doc;
                throw new Exception("Error thrown to test that update doesn't stop and error is caught");
            });
        } catch (Exception $e) {
            $this->assertEquals("Error thrown to test that update doesn't stop and error is caught", $e->getMessage());
        }

        // Test Update half of the documents
        $results = [];
        $count = $database->updateDocuments($collection, new Document([
            'string' => 'text📝 updated',
        ]), [
            Query::greaterThanEqual('integer', 5),
        ], onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(5, $count);

        foreach ($results as $document) {
            $this->assertEquals('text📝 updated', $document->getAttribute('string'));
        }

        $updatedDocuments = $database->find($collection, [
            Query::greaterThanEqual('integer', 5),
        ]);

        $this->assertCount(5, $updatedDocuments);
    }

    public function testReadPermissionsSuccess(): void
    {
        $this->initDocumentsFixture();
        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -5.55,
            'float_unsigned' => 5.55,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));

        $this->assertEquals(false, $document->isEmpty());

        $this->getDatabase()->getAuthorization()->cleanRoles();

        $document = $database->getDocument($document->getCollection(), $document->getId());
        $this->assertEquals(true, $document->isEmpty());

        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
    }

    public function testWritePermissionsSuccess(): void
    {
        $this->initDocumentsFixture();
        $this->getDatabase()->getAuthorization()->cleanRoles();

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->expectException(AuthorizationException::class);
        $database->createDocument($this->getDocumentsCollection(), new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -5.55,
            'float_unsigned' => 5.55,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));
    }

    public function testWritePermissionsUpdateFailure(): void
    {
        $this->initDocumentsFixture();
        $this->expectException(AuthorizationException::class);

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -5.55,
            'float_unsigned' => 5.55,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));

        $this->getDatabase()->getAuthorization()->cleanRoles();

        $document = $database->updateDocument($this->getDocumentsCollection(), $document->getId(), new Document([
            '$id' => Id::custom($document->getId()),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'string' => 'text📝',
            'integer_signed' => 6,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'float_signed' => -Database::MAX_DOUBLE,
            'float_unsigned' => Database::MAX_DOUBLE,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));

    }

    public function testUniqueIndexDuplicate(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->assertSame('uniqueIndex', $database->createIndex($this->getMoviesCollection(), Index::unique(key: 'uniqueIndex', attributes: ['name'], lengths: [128], orders: [OrderDirection::Asc]))->key);

        try {
            $database->createDocument($this->getMoviesCollection(), new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::read(Role::user('1')),
                    Permission::read(Role::user('2')),
                    Permission::create(Role::any()),
                    Permission::create(Role::user('1x')),
                    Permission::create(Role::user('2x')),
                    Permission::update(Role::any()),
                    Permission::update(Role::user('1x')),
                    Permission::update(Role::user('2x')),
                    Permission::delete(Role::any()),
                    Permission::delete(Role::user('1x')),
                    Permission::delete(Role::user('2x')),
                ],
                'name' => 'Frozen',
                'director' => 'Chris Buck & Jennifer Lee',
                'year' => 2013,
                'price' => 39.50,
                'active' => true,
                'genres' => ['animation', 'kids'],
                'with-dash' => 'Works4',
            ]));

            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertInstanceOf(DuplicateException::class, $e);
            $this->assertInstanceOf(UniqueException::class, $e);
        }
    }

    public function testUniqueIndexDuplicateUpdate(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        // Ensure the unique index exists (created in testUniqueIndexDuplicate)
        try {
            $database->createIndex($this->getMoviesCollection(), Index::unique(key: 'uniqueIndex', attributes: ['name'], lengths: [128], orders: [OrderDirection::Asc]));
        } catch (\Throwable) {
            // Index may already exist
        }

        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());
        // create document then update to conflict with index
        $document = $database->createDocument($this->getMoviesCollection(), new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::read(Role::user('1')),
                Permission::read(Role::user('2')),
                Permission::create(Role::any()),
                Permission::create(Role::user('1x')),
                Permission::create(Role::user('2x')),
                Permission::update(Role::any()),
                Permission::update(Role::user('1x')),
                Permission::update(Role::user('2x')),
                Permission::delete(Role::any()),
                Permission::delete(Role::user('1x')),
                Permission::delete(Role::user('2x')),
            ],
            'name' => 'Frozen 5',
            'director' => 'Chris Buck & Jennifer Lee',
            'year' => 2013,
            'price' => 39.50,
            'active' => true,
            'genres' => ['animation', 'kids'],
            'with-dash' => 'Works4',
        ]));

        try {
            $database->updateDocument($this->getMoviesCollection(), $document->getId(), $document->setAttribute('name', 'Frozen'));

            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertInstanceOf(DuplicateException::class, $e);
            $this->assertInstanceOf(UniqueException::class, $e);
        }

        $database->deleteDocument($this->getMoviesCollection(), $document->getId());
    }

    public function propagateBulkDocuments(string $collection, int $amount = 10, bool $documentSecurity = false): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        for ($i = 0; $i < $amount; $i++) {
            $database->createDocument($collection, new Document(
                array_merge([
                    '$id' => 'doc'.$i,
                    'text' => 'value'.$i,
                    'integer' => $i,
                ], $documentSecurity ? [
                    '$permissions' => [
                        Permission::create(Role::any()),
                        Permission::read(Role::any()),
                    ],
                ] : [])
            ));
        }
    }

    public function testFulltextIndexWithInteger(): void
    {
        $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectException(Exception::class);
            if (! $this->getDatabase()->getAdapter()->supports(Capability::IndexFulltext)) {
                $this->expectExceptionMessage('Fulltext index is not supported');
            } else {
                $this->expectExceptionMessage('Attribute "integer_signed" cannot be part of a fulltext index, must be of type string');
            }

            $database->createIndex($this->getDocumentsCollection(), Index::fulltext(key: 'fulltext_integer', attributes: ['string', 'integer_signed']));
        } else {
            $this->expectNotToPerformAssertions();

            return;
        }
    }

    public function testEnableDisableValidation(): void
    {
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'validation', permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createAttribute('validation', Attribute::string(key: 'name', size: 10));

        $database->createDocument('validation', new Document([
            '$id' => 'docwithmorethan36charsasitsidentifier',
            'name' => 'value1',
        ]));

        try {
            $database->find('validation', queries: [
                Query::equal('$id', ['docwithmorethan36charsasitsidentifier']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertNotSame('', $e->getMessage());
        }

        $database->setValidation(false);

        $database->find('validation', queries: [
            Query::equal('$id', ['docwithmorethan36charsasitsidentifier']),
        ]);

        $database->setValidation(true);

        try {
            $database->find('validation', queries: [
                Query::equal('$id', ['docwithmorethan36charsasitsidentifier']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertNotSame('', $e->getMessage());
        }

        $database->skipValidation(function () use ($database) {
            $database->find('validation', queries: [
                Query::equal('$id', ['docwithmorethan36charsasitsidentifier']),
            ]);
        });

        $database->setValidation(true);
    }

    public function testExceptionDuplicate(): void
    {
        $document = $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $document->setAttribute('$id', 'duplicated');
        $document->removeAttribute('$sequence');

        $database->createDocument($document->getCollection(), $document);
        $document->removeAttribute('$sequence');

        try {
            $database->createDocument($document->getCollection(), $document);
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertInstanceOf(DuplicateException::class, $e);
        }
    }

    public function testExceptionCaseInsensitiveDuplicate(): void
    {
        $document = $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $document->setAttribute('$id', 'caseSensitive');
        $document->removeAttribute('$sequence');

        $database->createDocument($document->getCollection(), $document);

        $document->setAttribute('$id', 'CaseSensitive');
        $document->removeAttribute('$sequence');

        try {
            $database->createDocument($document->getCollection(), $document);
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertInstanceOf(DuplicateException::class, $e);
        }
    }

    public function testEmptyTenant(): void
    {
        $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        if ($database->getAdapter()->hasSharedTables()) {
            $documents = $database->find(
                $this->getDocumentsCollection(),
                [Query::select(['*'])] // Mongo bug with Integer UID
            );

            $document = $documents[0];
            $doc = $database->getDocument($document->getCollection(), $document->getId());
            $this->assertEquals($document->getTenant(), $doc->getTenant());

            return;
        }

        $doc = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'string' => 'tenant_test',
            'integer_signed' => 1,
            'integer_unsigned' => 1,
            'bigint_signed' => 1,
            'bigint_unsigned' => 1,
            'float_signed' => 1.0,
            'float_unsigned' => 1.0,
            'boolean' => true,
            'colors' => ['red'],
            'empty' => [],
            'with-dash' => 'test',
        ]));

        $this->assertArrayHasKey('$id', $doc);
        $this->assertArrayNotHasKey('$tenant', $doc);

        $document = $database->getDocument($this->getDocumentsCollection(), $doc->getId());
        $this->assertArrayHasKey('$id', $document);
        $this->assertArrayNotHasKey('$tenant', $document);

        $document = $database->updateDocument($this->getDocumentsCollection(), $document->getId(), $document);
        $this->assertArrayHasKey('$id', $document);
        $this->assertArrayNotHasKey('$tenant', $document);

        $database->deleteDocument($this->getDocumentsCollection(), $document->getId());
    }

    public function testDateTimeDocument(): void
    {
        /**
         * @var Database $database
         */
        $database = $this->getDatabase();
        $collection = 'create_modify_dates';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128))->key);
        $this->assertSame('datetime', $database->createAttribute($collection, Attribute::datetime(key: 'datetime'))->key);

        $date = '2000-01-01T10:00:00.000+00:00';
        // test - default behaviour of external datetime attribute not changed
        $doc = $database->createDocument($collection, new Document([
            '$id' => 'doc1',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()), Permission::update(Role::any())],
            'datetime' => '',
        ]));
        $this->assertNotEmpty($doc->getAttribute('datetime'));
        $this->assertNotEmpty($doc->getAttribute('$createdAt'));
        $this->assertNotEmpty($doc->getAttribute('$updatedAt'));

        $doc = $database->getDocument($collection, 'doc1');
        $this->assertNotEmpty($doc->getAttribute('datetime'));
        $this->assertNotEmpty($doc->getAttribute('$createdAt'));
        $this->assertNotEmpty($doc->getAttribute('$updatedAt'));

        $database->setPreserveDates(true);
        // test - modifying $createdAt and $updatedAt
        $doc = $database->createDocument($collection, new Document([
            '$id' => 'doc2',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()), Permission::update(Role::any())],
            '$createdAt' => $date,
        ]));

        $this->assertEquals($doc->getAttribute('$createdAt'), $date);
        $this->assertNotEmpty($doc->getAttribute('$updatedAt'));
        $this->assertNotEquals($doc->getAttribute('$updatedAt'), $date);

        $doc = $database->getDocument($collection, 'doc2');

        $this->assertEquals($doc->getAttribute('$createdAt'), $date);
        $this->assertNotEmpty($doc->getAttribute('$updatedAt'));
        $this->assertNotEquals($doc->getAttribute('$updatedAt'), $date);

        $database->setPreserveDates(false);
        $database->deleteCollection($collection);
    }

    public function testUpsertDateOperations(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'upsert_date_operations';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128))->key);

        $database->setPreserveDates(true);

        $createDate = '2000-01-01T10:00:00.000+00:00';
        $updateDate = '2000-02-01T15:30:00.000+00:00';
        $date1 = '2000-01-01T10:00:00.000+00:00';
        $date2 = '2000-02-01T15:30:00.000+00:00';
        $date3 = '2000-03-01T20:45:00.000+00:00';
        $permissions = [Permission::read(Role::any()), Permission::write(Role::any()), Permission::update(Role::any())];

        // Test 1: Upsert new document with custom createdAt
        $upsertResults = [];
        $database->upsertDocuments($collection, [
            new Document([
                '$id' => 'upsert1',
                '$permissions' => $permissions,
                'string' => 'upsert1_initial',
                '$createdAt' => $createDate,
            ]),
        ], onNext: function ($doc) use (&$upsertResults) {
            $upsertResults[] = $doc;
        });
        $upsertDoc1 = $upsertResults[0];

        $this->assertEquals($createDate, $upsertDoc1->getAttribute('$createdAt'));
        $this->assertNotEquals($createDate, $upsertDoc1->getAttribute('$updatedAt'));

        // Test 2: Upsert existing document with custom updatedAt
        $upsertDoc1->setAttribute('string', 'upsert1_updated');
        $upsertDoc1->setAttribute('$updatedAt', $updateDate);
        $updatedUpsertResults = [];
        $database->upsertDocuments($collection, [$upsertDoc1], onNext: function ($doc) use (&$updatedUpsertResults) {
            $updatedUpsertResults[] = $doc;
        });
        $updatedUpsertDoc1 = $updatedUpsertResults[0];

        $this->assertEquals($createDate, $updatedUpsertDoc1->getAttribute('$createdAt'));
        $this->assertEquals($updateDate, $updatedUpsertDoc1->getAttribute('$updatedAt'));

        // Test 3: Upsert new document with both custom dates
        $upsertResults2 = [];
        $database->upsertDocuments($collection, [
            new Document([
                '$id' => 'upsert2',
                '$permissions' => $permissions,
                'string' => 'upsert2_both_dates',
                '$createdAt' => $createDate,
                '$updatedAt' => $updateDate,
            ]),
        ], onNext: function ($doc) use (&$upsertResults2) {
            $upsertResults2[] = $doc;
        });
        $upsertDoc2 = $upsertResults2[0];

        $this->assertEquals($createDate, $upsertDoc2->getAttribute('$createdAt'));
        $this->assertEquals($updateDate, $upsertDoc2->getAttribute('$updatedAt'));

        // Test 4: Upsert existing document with different dates
        $upsertDoc2->setAttribute('string', 'upsert2_updated');
        $upsertDoc2->setAttribute('$createdAt', $date3);
        $upsertDoc2->setAttribute('$updatedAt', $date3);
        $updatedUpsertResults2 = [];
        $database->upsertDocuments($collection, [$upsertDoc2], onNext: function ($doc) use (&$updatedUpsertResults2) {
            $updatedUpsertResults2[] = $doc;
        });
        $updatedUpsertDoc2 = $updatedUpsertResults2[0];

        $this->assertEquals($date3, $updatedUpsertDoc2->getAttribute('$createdAt'));
        $this->assertEquals($date3, $updatedUpsertDoc2->getAttribute('$updatedAt'));

        // Test 5: Upsert with preserve dates disabled
        $database->setPreserveDates(false);

        $customDate = '2000-01-01T10:00:00.000+00:00';
        $upsertResults3 = [];
        $database->upsertDocuments($collection, [
            new Document([
                '$id' => 'upsert3',
                '$permissions' => $permissions,
                'string' => 'upsert3_disabled',
                '$createdAt' => $customDate,
                '$updatedAt' => $customDate,
            ]),
        ], onNext: function ($doc) use (&$upsertResults3) {
            $upsertResults3[] = $doc;
        });
        $upsertDoc3 = $upsertResults3[0];

        $this->assertNotEquals($customDate, $upsertDoc3->getAttribute('$createdAt'));
        $this->assertNotEquals($customDate, $upsertDoc3->getAttribute('$updatedAt'));

        // Update with custom dates should also be ignored
        $upsertDoc3->setAttribute('string', 'upsert3_updated');
        $upsertDoc3->setAttribute('$createdAt', $customDate);
        $upsertDoc3->setAttribute('$updatedAt', $customDate);
        $updatedUpsertResults3 = [];
        $database->upsertDocuments($collection, [$upsertDoc3], onNext: function ($doc) use (&$updatedUpsertResults3) {
            $updatedUpsertResults3[] = $doc;
        });
        $updatedUpsertDoc3 = $updatedUpsertResults3[0];

        $this->assertNotEquals($customDate, $updatedUpsertDoc3->getAttribute('$createdAt'));
        $this->assertNotEquals($customDate, $updatedUpsertDoc3->getAttribute('$updatedAt'));

        // Test 6: Bulk upsert operations with custom dates
        $database->setPreserveDates(true);

        // Test 7: Bulk upsert with different date configurations
        $upsertDocuments = [
            new Document([
                '$id' => 'bulk_upsert1',
                '$permissions' => $permissions,
                'string' => 'bulk_upsert1_initial',
                '$createdAt' => $createDate,
            ]),
            new Document([
                '$id' => 'bulk_upsert2',
                '$permissions' => $permissions,
                'string' => 'bulk_upsert2_initial',
                '$updatedAt' => $updateDate,
            ]),
            new Document([
                '$id' => 'bulk_upsert3',
                '$permissions' => $permissions,
                'string' => 'bulk_upsert3_initial',
                '$createdAt' => $createDate,
                '$updatedAt' => $updateDate,
            ]),
            new Document([
                '$id' => 'bulk_upsert4',
                '$permissions' => $permissions,
                'string' => 'bulk_upsert4_initial',
            ]),
        ];

        $bulkUpsertResults = [];
        $database->upsertDocuments($collection, $upsertDocuments, onNext: function ($doc) use (&$bulkUpsertResults) {
            $bulkUpsertResults[] = $doc;
        });

        // Test 8: Verify initial bulk upsert state
        foreach (['bulk_upsert1', 'bulk_upsert3'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($createDate, $doc->getAttribute('$createdAt'), "createdAt mismatch for $id");
        }

        foreach (['bulk_upsert2', 'bulk_upsert3'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($updateDate, $doc->getAttribute('$updatedAt'), "updatedAt mismatch for $id");
        }

        foreach (['bulk_upsert4'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertNotEmpty($doc->getAttribute('$createdAt'), "createdAt missing for $id");
            $this->assertNotEmpty($doc->getAttribute('$updatedAt'), "updatedAt missing for $id");
        }

        // Test 9: Bulk upsert update with custom dates using updateDocuments
        $newDate = '2000-04-01T12:00:00.000+00:00';
        $updateUpsertDoc = new Document([
            'string' => 'bulk_upsert_updated',
            '$createdAt' => $newDate,
            '$updatedAt' => $newDate,
        ]);

        $upsertIds = [];
        foreach ($upsertDocuments as $doc) {
            $upsertIds[] = $doc->getId();
        }

        $database->updateDocuments($collection, $updateUpsertDoc, [
            Query::equal('$id', $upsertIds),
        ]);

        foreach ($upsertIds as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($newDate, $doc->getAttribute('$createdAt'), "createdAt mismatch for $id");
            $this->assertEquals($newDate, $doc->getAttribute('$updatedAt'), "updatedAt mismatch for $id");
            $this->assertEquals('bulk_upsert_updated', $doc->getAttribute('string'), "string mismatch for $id");
        }

        // Test 10: checking by passing null to each
        $updateUpsertDoc = new Document([
            'string' => 'bulk_upsert_updated',
            '$createdAt' => null,
            '$updatedAt' => null,
        ]);

        $upsertIds = [];
        foreach ($upsertDocuments as $doc) {
            $upsertIds[] = $doc->getId();
        }

        $database->updateDocuments($collection, $updateUpsertDoc, [
            Query::equal('$id', $upsertIds),
        ]);

        foreach ($upsertIds as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertNotEmpty($doc->getAttribute('$createdAt'), "createdAt mismatch for $id");
            $this->assertNotEmpty($doc->getAttribute('$updatedAt'), "updatedAt mismatch for $id");
        }

        // Test 11: Bulk upsert operations with upsertDocuments
        $upsertUpdateDocuments = [];
        foreach ($upsertDocuments as $doc) {
            $updatedDoc = clone $doc;
            $updatedDoc->setAttribute('string', 'bulk_upsert_updated_via_upsert');
            $updatedDoc->setAttribute('$createdAt', $newDate);
            $updatedDoc->setAttribute('$updatedAt', $newDate);
            $upsertUpdateDocuments[] = $updatedDoc;
        }

        $upsertUpdateResults = [];
        $countUpsertUpdate = $database->upsertDocuments($collection, $upsertUpdateDocuments, onNext: function ($doc) use (&$upsertUpdateResults) {
            $upsertUpdateResults[] = $doc;
        });
        $this->assertEquals(4, $countUpsertUpdate);

        foreach ($upsertUpdateResults as $doc) {
            $this->assertEquals($newDate, $doc->getAttribute('$createdAt'), 'createdAt mismatch for upsert update');
            $this->assertEquals($newDate, $doc->getAttribute('$updatedAt'), 'updatedAt mismatch for upsert update');
            $this->assertEquals('bulk_upsert_updated_via_upsert', $doc->getAttribute('string'), 'string mismatch for upsert update');
        }

        // Test 12: Bulk upsert with preserve dates disabled
        $database->setPreserveDates(false);

        $customDate = 'should be ignored anyways so no error';
        $upsertDisabledDocuments = [];
        foreach ($upsertDocuments as $doc) {
            $disabledDoc = clone $doc;
            $disabledDoc->setAttribute('string', 'bulk_upsert_disabled');
            $disabledDoc->setAttribute('$createdAt', $customDate);
            $disabledDoc->setAttribute('$updatedAt', $customDate);
            $upsertDisabledDocuments[] = $disabledDoc;
        }

        $upsertDisabledResults = [];
        $countUpsertDisabled = $database->upsertDocuments($collection, $upsertDisabledDocuments, onNext: function ($doc) use (&$upsertDisabledResults) {
            $upsertDisabledResults[] = $doc;
        });
        $this->assertEquals(4, $countUpsertDisabled);

        foreach ($upsertDisabledResults as $doc) {
            $this->assertNotEquals($customDate, $doc->getAttribute('$createdAt'), 'createdAt should not be custom date when disabled');
            $this->assertNotEquals($customDate, $doc->getAttribute('$updatedAt'), 'updatedAt should not be custom date when disabled');
            $this->assertEquals('bulk_upsert_disabled', $doc->getAttribute('string'), 'string mismatch for disabled upsert');
        }

        $database->setPreserveDates(false);
        $database->deleteCollection($collection);
    }

    public function testUpdateDocumentsCount(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collectionName = 'update_count';
        $database->createCollection(Collection::create(id: $collectionName));

        $database->createAttribute($collectionName, Attribute::string(key: 'key', size: 60));
        $database->createAttribute($collectionName, Attribute::string(key: 'value', size: 60));

        $permissions = [Permission::read(Role::any()), Permission::write(Role::any()), Permission::update(Role::any())];

        $docs = [
            new Document([
                '$id' => 'bulk_upsert1',
                '$permissions' => $permissions,
                'key' => 'bulk_upsert1_initial',
            ]),
            new Document([
                '$id' => 'bulk_upsert2',
                '$permissions' => $permissions,
                'key' => 'bulk_upsert2_initial',
            ]),
            new Document([
                '$id' => 'bulk_upsert3',
                '$permissions' => $permissions,
                'key' => 'bulk_upsert3_initial',
            ]),
            new Document([
                '$id' => 'bulk_upsert4',
                '$permissions' => $permissions,
                'key' => 'bulk_upsert4_initial',
            ]),
        ];
        $upsertUpdateResults = [];
        $count = $database->upsertDocuments($collectionName, $docs, onNext: function ($doc) use (&$upsertUpdateResults) {
            $upsertUpdateResults[] = $doc;
        });
        $this->assertCount(4, $upsertUpdateResults);
        $this->assertEquals(4, $count);

        $updates = new Document(['value' => 'test']);
        $newDocs = [];
        $count = $database->updateDocuments($collectionName, $updates, onNext: function ($doc) use (&$newDocs) {
            $newDocs[] = $doc;
        });

        $this->assertCount(4, $newDocs);
        $this->assertEquals(4, $count);

        $database->deleteCollection($collectionName);
    }

    public function testUpsertWithJSONFilters(): void
    {
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create collection with JSON filter attribute
        $collection = Id::unique();
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createAttribute($collection, Attribute::string(key: 'name', size: 128, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'metadata', size: 4000, required: true, filters: [Filter::Json]));

        $permissions = [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        // Test 1: Insertion (createDocument) with JSON filter
        $docId1 = 'json-doc-1';
        $initialMetadata = [
            'version' => '1.0.0',
            'tags' => ['php', 'database'],
            'config' => [
                'debug' => false,
                'timeout' => 30,
            ],
        ];

        $document1 = $database->createDocument($collection, new Document([
            '$id' => $docId1,
            'name' => 'Initial Document',
            'metadata' => $initialMetadata,
            '$permissions' => $permissions,
        ]));

        $this->assertEquals($docId1, $document1->getId());
        $this->assertEquals('Initial Document', $document1->getAttribute('name'));
        $this->assertIsArray($document1->getAttribute('metadata'));
        $this->assertEquals('1.0.0', $document1->getAttribute('metadata')['version']);
        $this->assertEquals(['php', 'database'], $document1->getAttribute('metadata')['tags']);

        // Test 2: Update (updateDocument) with modified JSON filter
        $updatedMetadata = [
            'version' => '2.0.0',
            'tags' => ['php', 'database', 'json'],
            'config' => [
                'debug' => true,
                'timeout' => 60,
                'cache' => true,
            ],
            'updated' => true,
        ];

        $document1->setAttribute('name', 'Updated Document');
        $document1->setAttribute('metadata', $updatedMetadata);

        $updatedDoc = $database->updateDocument($collection, $docId1, $document1);

        $this->assertEquals($docId1, $updatedDoc->getId());
        $this->assertEquals('Updated Document', $updatedDoc->getAttribute('name'));
        $this->assertIsArray($updatedDoc->getAttribute('metadata'));
        $metadata = $updatedDoc->getArray('metadata');
        $this->assertEquals('2.0.0', $metadata['version']);
        $this->assertEquals(['php', 'database', 'json'], $metadata['tags']);
        $config = $metadata['config'] ?? null;
        $this->assertIsArray($config);
        $this->assertTrue($config['debug']);
        $this->assertTrue($metadata['updated']);

        // Test 3: Upsert - Create new document (upsertDocument)
        $docId2 = 'json-doc-2';
        $newMetadata = [
            'version' => '1.5.0',
            'tags' => ['javascript', 'node'],
            'config' => [
                'debug' => false,
                'timeout' => 45,
            ],
        ];

        $document2 = new Document([
            '$id' => $docId2,
            'name' => 'New Upsert Document',
            'metadata' => $newMetadata,
            '$permissions' => $permissions,
        ]);

        $upsertedDoc = $database->upsertDocument($collection, $document2);

        $this->assertEquals($docId2, $upsertedDoc->getId());
        $this->assertEquals('New Upsert Document', $upsertedDoc->getAttribute('name'));
        $this->assertIsArray($upsertedDoc->getAttribute('metadata'));
        $this->assertEquals('1.5.0', $upsertedDoc->getAttribute('metadata')['version']);

        // Test 4: Upsert - Update existing document (upsertDocument)
        $document2->setAttribute('name', 'Updated Upsert Document');
        $document2->setAttribute('metadata', [
            'version' => '2.5.0',
            'tags' => ['javascript', 'node', 'typescript'],
            'config' => [
                'debug' => true,
                'timeout' => 90,
            ],
            'migrated' => true,
        ]);

        $upsertedDoc2 = $database->upsertDocument($collection, $document2);

        $this->assertEquals($docId2, $upsertedDoc2->getId());
        $this->assertEquals('Updated Upsert Document', $upsertedDoc2->getAttribute('name'));
        $this->assertIsArray($upsertedDoc2->getAttribute('metadata'));
        $this->assertEquals('2.5.0', $upsertedDoc2->getAttribute('metadata')['version']);
        $this->assertEquals(['javascript', 'node', 'typescript'], $upsertedDoc2->getAttribute('metadata')['tags']);
        $this->assertTrue($upsertedDoc2->getAttribute('metadata')['migrated']);

        // Test 5: Upsert - Bulk upsertDocuments (create and update)
        $docId3 = 'json-doc-3';
        $docId4 = 'json-doc-4';

        $bulkDocuments = [
            new Document([
                '$id' => $docId3,
                'name' => 'Bulk Upsert 1',
                'metadata' => [
                    'version' => '3.0.0',
                    'tags' => ['python', 'flask'],
                    'config' => ['debug' => false],
                ],
                '$permissions' => $permissions,
            ]),
            new Document([
                '$id' => $docId4,
                'name' => 'Bulk Upsert 2',
                'metadata' => [
                    'version' => '3.1.0',
                    'tags' => ['go', 'golang'],
                    'config' => ['debug' => true],
                ],
                '$permissions' => $permissions,
            ]),
            // Update existing document
            new Document([
                '$id' => $docId1,
                'name' => 'Bulk Updated Document',
                'metadata' => [
                    'version' => '3.0.0',
                    'tags' => ['php', 'database', 'bulk'],
                    'config' => [
                        'debug' => false,
                        'timeout' => 120,
                    ],
                    'bulkUpdated' => true,
                ],
                '$permissions' => $permissions,
            ]),
        ];

        $count = $database->upsertDocuments($collection, $bulkDocuments);
        $this->assertEquals(3, $count);

        // Verify bulk upsert results
        $bulkDoc1 = $database->getDocument($collection, $docId3);
        $this->assertEquals('Bulk Upsert 1', $bulkDoc1->getAttribute('name'));
        $this->assertEquals('3.0.0', $bulkDoc1->getArray('metadata')['version']);

        $bulkDoc2 = $database->getDocument($collection, $docId4);
        $this->assertEquals('Bulk Upsert 2', $bulkDoc2->getAttribute('name'));
        $this->assertEquals('3.1.0', $bulkDoc2->getArray('metadata')['version']);

        $bulkDoc3 = $database->getDocument($collection, $docId1);
        $this->assertEquals('Bulk Updated Document', $bulkDoc3->getAttribute('name'));
        $bulkMetadata = $bulkDoc3->getArray('metadata');
        $this->assertEquals('3.0.0', $bulkMetadata['version']);
        $this->assertTrue($bulkMetadata['bulkUpdated']);

        // Cleanup
        $database->deleteCollection($collection);
    }

    public function testFindRegex(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        // Determine regex support type
        $supportsPCRE = ! $this->usesPosixRegex();
        $supportsPOSIX = $this->usesPosixRegex();

        // Determine word boundary pattern based on support
        $wordBoundaryPattern = null;
        $wordBoundaryPatternPHP = null;
        if ($supportsPCRE) {
            $wordBoundaryPattern = '\\b'; // PCRE uses \b
            $wordBoundaryPatternPHP = '\\b'; // PHP preg_match uses \b
        } elseif ($supportsPOSIX) {
            $wordBoundaryPattern = '\\y'; // POSIX uses \y
            $wordBoundaryPatternPHP = '\\b'; // PHP preg_match still uses \b for verification
        }

        $database->createCollection(Collection::create(id: 'moviesRegex', permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->assertSame('name', $database->createAttribute('moviesRegex', Attribute::string(key: 'name', size: 128, required: true))->key);
            $this->assertSame('director', $database->createAttribute('moviesRegex', Attribute::string(key: 'director', size: 128, required: true))->key);
            $this->assertSame('year', $database->createAttribute('moviesRegex', Attribute::integer(key: 'year', required: true))->key);
        }

        if ($database->getAdapter()->supports(Capability::IndexTrigram)) {
            $database->createIndex('moviesRegex', Index::trigram(key: 'trigram_name', attributes: ['name']));
            $database->createIndex('moviesRegex', Index::trigram(key: 'trigram_director', attributes: ['director']));
        }

        // Create test documents
        $database->createDocuments('moviesRegex', [
            new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Frozen',
                'director' => 'Chris Buck & Jennifer Lee',
                'year' => 2013,
            ]),
            new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Frozen II',
                'director' => 'Chris Buck & Jennifer Lee',
                'year' => 2019,
            ]),
            new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Captain America: The First Avenger',
                'director' => 'Joe Johnston',
                'year' => 2011,
            ]),
            new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Captain Marvel',
                'director' => 'Anna Boden & Ryan Fleck',
                'year' => 2019,
            ]),
            new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Work in Progress',
                'director' => 'TBD',
                'year' => 2025,
            ]),
            new Document([
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Work in Progress 2',
                'director' => 'TBD',
                'year' => 2026,
            ]),
        ]);

        // Helper function to verify regex query completeness
        /**
         * @param  list<Document>  $queryResults
         */
        $verifyRegexQuery = function (string $attribute, string $regexPattern, array $queryResults) use ($database): void {
            /** @var list<Document> $queryResults */
            // Convert database regex pattern to PHP regex format.
            // POSIX-style word boundary (\y) is not supported by PHP PCRE, so map it to \b.
            $normalizedPattern = str_replace('\y', '\b', $regexPattern);
            $phpPattern = '/'.str_replace('/', '\/', $normalizedPattern).'/';

            // Get all documents to manually verify
            $allDocuments = $database->find('moviesRegex');

            // Manually filter documents that match the pattern
            $expectedMatches = [];
            foreach ($allDocuments as $doc) {
                $value = $doc->getAttribute($attribute);
                $this->assertIsString($value);
                if (preg_match($phpPattern, $value)) {
                    $expectedMatches[] = $doc->getId();
                }
            }

            $actualMatches = [];
            foreach ($queryResults as $result) {
                $actualMatches[] = $result->getId();
                $value = $result->getAttribute($attribute);
                $this->assertIsString($value);
                $this->assertTrue(
                    (bool) preg_match($phpPattern, $value),
                    "Document '{$result->getId()}' with {$attribute}='{$value}' should match pattern '{$regexPattern}'"
                );
            }

            // Verify all expected documents are returned (no missing)
            sort($expectedMatches);
            sort($actualMatches);
            $this->assertEquals(
                $expectedMatches,
                $actualMatches,
                "Query should return exactly the documents matching pattern '{$regexPattern}' on attribute '{$attribute}'"
            );
        };

        // Test basic regex pattern - match movies starting with 'Captain'
        // Note: Pattern format may vary by adapter (MongoDB uses regex strings, SQL uses REGEXP)
        $pattern = '/^Captain/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', '^Captain'),
        ]);

        // Verify completeness: all matching documents returned, no extra documents
        $verifyRegexQuery('name', '^Captain', $documents);

        // Verify expected documents are included
        $names = array_map(fn ($doc) => $doc->getAttribute('name'), $documents);
        $this->assertTrue(in_array('Captain America: The First Avenger', $names));
        $this->assertTrue(in_array('Captain Marvel', $names));

        // Test regex pattern - match movies containing 'Frozen'
        $pattern = '/Frozen/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', 'Frozen'),
        ]);

        // Verify completeness: all matching documents returned, no extra documents
        $verifyRegexQuery('name', 'Frozen', $documents);

        // Test regex pattern - match exact title 'Frozen'
        $exactFrozenDocuments = $database->find('moviesRegex', [
            Query::regex('name', '^Frozen$'),
        ]);
        $verifyRegexQuery('name', '^Frozen$', $exactFrozenDocuments);
        $this->assertCount(1, $exactFrozenDocuments, 'Exact ^Frozen$ regex should return only one document');
        // Verify expected documents are included
        $names = array_map(fn ($doc) => $doc->getAttribute('name'), $documents);
        $this->assertTrue(in_array('Frozen', $names));
        $this->assertTrue(in_array('Frozen II', $names));

        // Test regex pattern - match movies ending with 'Marvel'
        $pattern = '/Marvel$/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', 'Marvel$'),
        ]);

        // Verify completeness: all matching documents returned, no extra documents
        $verifyRegexQuery('name', 'Marvel$', $documents);

        $this->assertEquals(1, count($documents)); // Only Captain Marvel
        $this->assertEquals('Captain Marvel', $documents[0]->getAttribute('name'));

        // Test regex pattern - match movies with 'Work' in the name
        $pattern = '/.*Work.*/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', '.*Work.*'),
        ]);

        // Verify completeness: all matching documents returned, no extra documents
        $verifyRegexQuery('name', '.*Work.*', $documents);

        // Verify expected documents are included
        $names = array_map(fn ($doc) => $doc->getAttribute('name'), $documents);
        $this->assertTrue(in_array('Work in Progress', $names));
        $this->assertTrue(in_array('Work in Progress 2', $names));

        // Test regex pattern - match movies with 'Buck' in director
        $pattern = '/.*Buck.*/';
        $documents = $database->find('moviesRegex', [
            Query::regex('director', '.*Buck.*'),
        ]);

        // Verify completeness: all matching documents returned, no extra documents
        $verifyRegexQuery('director', '.*Buck.*', $documents);

        // Verify expected documents are included
        $names = array_map(fn ($doc) => $doc->getAttribute('name'), $documents);
        $this->assertTrue(in_array('Frozen', $names));
        $this->assertTrue(in_array('Frozen II', $names));

        // Test regex with case pattern - adapters may be case-sensitive or case-insensitive
        // MySQL/MariaDB REGEXP is case-insensitive by default, MongoDB is case-sensitive
        $patternCaseSensitive = '/captain/';
        $patternCaseInsensitive = '/captain/i';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', 'captain'), // lowercase
        ]);

        // Verify all returned documents match the pattern (case-insensitive check for verification)
        foreach ($documents as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);            // Verify that returned documents contain 'captain' (case-insensitive check)
            $this->assertTrue(
                (bool) preg_match($patternCaseInsensitive, $name),
                "Document '{$name}' should match pattern 'captain' (case-insensitive check)"
            );
        }

        // Verify completeness: Check what the database actually returns
        // Some adapters (MongoDB) are case-sensitive, others (MySQL/MariaDB) are case-insensitive
        // We'll determine expected matches based on case-sensitive matching (pure regex behavior)
        // If the adapter is case-insensitive, it will return more documents, which is fine
        $allDocuments = $database->find('moviesRegex');
        $expectedMatchesCaseSensitive = [];
        $expectedMatchesCaseInsensitive = [];
        foreach ($allDocuments as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            if (preg_match($patternCaseSensitive, $name)) {
                $expectedMatchesCaseSensitive[] = $doc->getId();
            }
            if (preg_match($patternCaseInsensitive, $name)) {
                $expectedMatchesCaseInsensitive[] = $doc->getId();
            }
        }

        $actualMatches = array_map(fn ($doc) => $doc->getId(), $documents);
        sort($actualMatches);

        // The database might be case-sensitive (MongoDB) or case-insensitive (MySQL/MariaDB)
        // Check which one matches the actual results
        sort($expectedMatchesCaseSensitive);
        sort($expectedMatchesCaseInsensitive);

        // Verify that actual results match either case-sensitive or case-insensitive expectations
        $matchesCaseSensitive = ($expectedMatchesCaseSensitive === $actualMatches);
        $matchesCaseInsensitive = ($expectedMatchesCaseInsensitive === $actualMatches);

        $this->assertTrue(
            $matchesCaseSensitive || $matchesCaseInsensitive,
            'Query results should match either case-sensitive ('.count($expectedMatchesCaseSensitive).' docs) or case-insensitive ('.count($expectedMatchesCaseInsensitive).' docs) expectations. Got '.count($actualMatches).' documents.'
        );

        // Test regex with case-insensitive pattern (if adapter supports it via flags)
        // Test with uppercase to verify case sensitivity
        $pattern = '/Captain/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', 'Captain'), // uppercase
        ]);

        // Verify all returned documents match the pattern
        foreach ($documents as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            $this->assertTrue(
                (bool) preg_match($pattern, $name),
                "Document '{$name}' should match pattern 'Captain'"
            );
        }

        // Verify completeness
        $allDocuments = $database->find('moviesRegex');
        $expectedMatches = [];
        foreach ($allDocuments as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            if (preg_match($pattern, $name)) {
                $expectedMatches[] = $doc->getId();
            }
        }
        $actualMatches = array_map(fn ($doc) => $doc->getId(), $documents);
        sort($expectedMatches);
        sort($actualMatches);
        $this->assertEquals(
            $expectedMatches,
            $actualMatches,
            "Query should return exactly the documents matching pattern 'Captain'"
        );

        // Test regex combined with other queries
        $pattern = '/^Captain/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', '^Captain'),
            Query::greaterThan('year', 2010),
        ]);

        // Verify all returned documents match both conditions
        foreach ($documents as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            $year = $doc->getAttribute('year');
            $this->assertTrue(
                (bool) preg_match($pattern, $name),
                "Document '{$name}' should match pattern '{$pattern}'"
            );
            $this->assertGreaterThan(2010, $year, "Document '{$name}' should have year > 2010");
        }

        // Verify completeness: manually check all documents that match both conditions
        $allDocuments = $database->find('moviesRegex');
        $expectedMatches = [];
        foreach ($allDocuments as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            $year = $doc->getAttribute('year');
            if (preg_match($pattern, $name) && $year > 2010) {
                $expectedMatches[] = $doc->getId();
            }
        }
        $actualMatches = array_map(fn ($doc) => $doc->getId(), $documents);
        sort($expectedMatches);
        sort($actualMatches);
        $this->assertEquals(
            $expectedMatches,
            $actualMatches,
            "Query should return exactly the documents matching both regex '^Captain' and year > 2010"
        );

        // Test regex with limit
        $pattern = '/.*/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', '.*'), // Match all
            Query::limit(3),
        ]);

        $this->assertEquals(3, count($documents));

        // Verify all returned documents match the pattern (should match all)
        foreach ($documents as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            $this->assertTrue(
                (bool) preg_match($pattern, $name),
                "Document '{$name}' should match pattern '{$pattern}'"
            );
        }

        // Note: With limit, we can't verify completeness, but we can verify all returned match

        // Test regex with non-matching pattern
        $pattern = '/^NonExistentPattern$/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', '^NonExistentPattern$'),
        ]);

        $this->assertEquals(0, count($documents));

        // Verify no documents match (double-check by getting all and filtering)
        $allDocuments = $database->find('moviesRegex');
        $matchingCount = 0;
        foreach ($allDocuments as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            if (preg_match($pattern, $name)) {
                $matchingCount++;
            }
        }
        $this->assertEquals(0, $matchingCount, "No documents should match pattern '{$pattern}'");

        // Verify completeness: no documents should be returned
        $this->assertEquals([], array_map(fn ($doc) => $doc->getId(), $documents));

        // Test regex with special characters (should be escaped or handled properly)
        $pattern = '/.*:.*/';
        $documents = $database->find('moviesRegex', [
            Query::regex('name', '.*:.*'), // Match movies with colon
        ]);

        // Verify completeness: all matching documents returned, no extra documents
        $verifyRegexQuery('name', '.*:.*', $documents);

        // Verify expected document is included
        $names = array_map(fn ($doc) => $doc->getAttribute('name'), $documents);
        $this->assertTrue(in_array('Captain America: The First Avenger', $names));

        // ReDOS safety: ensure pathological patterns respond quickly and do not hang
        $catastrophicPattern = '(a+)+$';
        $start = microtime(true);
        $redosDocs = $database->find('moviesRegex', [
            Query::regex('name', $catastrophicPattern),
        ]);
        $elapsed = microtime(true) - $start;
        $this->assertLessThan(1.0, $elapsed, 'Regex evaluation should not be slow or vulnerable to ReDOS');
        $verifyRegexQuery('name', $catastrophicPattern, $redosDocs);
        $this->assertCount(0, $redosDocs, 'Pathological regex should not match any movie titles');

        // Test regex search pattern - match movies with word boundaries
        // Only test if word boundaries are supported (PCRE or POSIX)
        if ($wordBoundaryPattern !== null) {
            $dbPattern = $wordBoundaryPattern.'Work'.$wordBoundaryPattern;
            $phpPattern = '/'.$wordBoundaryPatternPHP.'Work'.$wordBoundaryPatternPHP.'/';
            $documents = $database->find('moviesRegex', [
                Query::regex('name', $dbPattern),
            ]);

            // Verify all returned documents match the pattern
            foreach ($documents as $doc) {
                $name = $doc->getAttribute('name');
                $this->assertIsString($name);
                $this->assertTrue(
                    (bool) preg_match($phpPattern, $name),
                    "Document '{$name}' should match pattern '{$dbPattern}'"
                );
            }

            // Verify completeness: manually check all documents
            $allDocuments = $database->find('moviesRegex');
            $expectedMatches = [];
            foreach ($allDocuments as $doc) {
                $name = $doc->getAttribute('name');
                $this->assertIsString($name);
                if (preg_match($phpPattern, $name)) {
                    $expectedMatches[] = $doc->getId();
                }
            }
            $actualMatches = array_map(fn ($doc) => $doc->getId(), $documents);
            sort($expectedMatches);
            sort($actualMatches);
            $this->assertEquals(
                $expectedMatches,
                $actualMatches,
                "Query should return exactly the documents matching pattern '{$dbPattern}'"
            );
        }

        // Test regex search with multiple patterns - match movies containing 'Captain' or 'Frozen'
        $pattern1 = '/Captain/';
        $pattern2 = '/Frozen/';
        $documents = $database->find('moviesRegex', [
            Query::or([
                Query::regex('name', 'Captain'),
                Query::regex('name', 'Frozen'),
            ]),
        ]);

        // Verify all returned documents match at least one pattern
        foreach ($documents as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            $matchesPattern1 = (bool) preg_match($pattern1, $name);
            $matchesPattern2 = (bool) preg_match($pattern2, $name);
            $this->assertTrue(
                $matchesPattern1 || $matchesPattern2,
                "Document '{$name}' should match either pattern 'Captain' or 'Frozen'"
            );
        }

        // Verify completeness: manually check all documents
        $allDocuments = $database->find('moviesRegex');
        $expectedMatches = [];
        foreach ($allDocuments as $doc) {
            $name = $doc->getAttribute('name');
            $this->assertIsString($name);
            if (preg_match($pattern1, $name) || preg_match($pattern2, $name)) {
                $expectedMatches[] = $doc->getId();
            }
        }
        $actualMatches = array_map(fn ($doc) => $doc->getId(), $documents);
        sort($expectedMatches);
        sort($actualMatches);
        $this->assertEquals(
            $expectedMatches,
            $actualMatches,
            "Query should return exactly the documents matching pattern 'Captain' OR 'Frozen'"
        );
        $database->deleteCollection('moviesRegex');
    }

    /**
     * A pattern the engine cannot compile failed as an unmapped PDOException on the SQL engines and a raw driver
     * error on MongoDB, and matched nothing on SQLite, Memory and Redis. Every adapter refuses it as a query error.
     */
    public function testInvalidRegexIsAQueryError(): void
    {
        $database = $this->getDatabase();
        $collection = 'invalid_regex_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'text', size: 100, required: true)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $database->createDocument($collection, new Document([
            'text' => 'target',
            '$permissions' => [Permission::read(Role::any())],
        ]));

        foreach (['((', '[', 'a{2,1}', ')', '*a'] as $pattern) {
            foreach (['find' => fn () => $database->find($collection, [Query::regex('text', $pattern)]), 'count' => fn () => $database->count($collection, [Query::regex('text', $pattern)])] as $read => $call) {
                try {
                    $call();
                    $this->fail("{$read}() refuses the pattern {$pattern}");
                } catch (QueryException $e) {
                    $this->assertSame('Invalid regular expression', $e->getMessage(), "{$read}() of {$pattern}");
                }
            }
        }

        $this->assertCount(1, $database->find($collection, [Query::regex('text', '^tar')]));

        $database->deleteCollection($collection);
    }

    public function testRegexInjection(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        $collectionName = 'injectionTest';
        $database->createCollection(Collection::create(id: $collectionName, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->assertSame('text', $database->createAttribute($collectionName, Attribute::string(key: 'text', size: 1000, required: true))->key);
        }

        // Create test documents - one that should match, one that shouldn't
        $database->createDocument($collectionName, new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'text' => 'target',
        ]));

        $database->createDocument($collectionName, new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'text' => 'other',
        ]));

        // SQL injection attempts - these should NOT return the "other" document
        $sqlInjectionPatterns = [
            "target') OR '1'='1",           // SQL injection attempt
            "target' OR 1=1--",            // SQL injection with comment
            "target' OR 'x'='x",           // SQL injection attempt
            "target' UNION SELECT *--",     // SQL UNION injection
        ];

        // MongoDB injection attempts - these should NOT return the "other" document
        $mongoInjectionPatterns = [
            'target" || "1"=="1',          // MongoDB injection attempt
            'target" || true',              // MongoDB boolean injection
            'target"} || {"text": "other"}', // MongoDB operator injection
        ];

        $allInjectionPatterns = array_merge($sqlInjectionPatterns, $mongoInjectionPatterns);

        foreach ($allInjectionPatterns as $pattern) {
            try {
                $results = $database->find($collectionName, [
                    Query::regex('text', $pattern),
                ]);

                // Critical check: if injection succeeded, we might get the "other" document
                // which should NOT match a pattern starting with "target"
                $foundOther = false;
                foreach ($results as $doc) {
                    $text = $doc->getAttribute('text');
                    $this->assertIsString($text);
                    if ($text === 'other') {
                        $foundOther = true;

                        // Verify that "other" doesn't actually match the pattern as a regex
                        $matches = @preg_match('/'.str_replace('/', '\/', $pattern).'/', $text);
                        if ($matches === 0 || $matches === false) {
                            // "other" doesn't match the pattern but was returned
                            // This indicates potential injection vulnerability
                            $this->fail(
                                "Potential injection detected: Pattern '{$pattern}' returned document 'other' ".
                                "which doesn't match the pattern. This suggests SQL/MongoDB injection may have succeeded."
                            );
                        }
                    }
                }

                // Additional verification: check that all returned documents actually match the pattern
                foreach ($results as $doc) {
                    $text = $doc->getAttribute('text');
                    $this->assertIsString($text);
                    $matches = @preg_match('/'.str_replace('/', '\/', $pattern).'/', $text);

                    // If pattern is invalid, skip validation
                    if ($matches === false) {
                        continue;
                    }

                    // If document doesn't match but was returned, it's suspicious
                    if ($matches === 0) {
                        $this->fail(
                            "Potential injection: Document '{$text}' was returned for pattern '{$pattern}' ".
                            "but doesn't match the regex pattern."
                        );
                    }
                }

            } catch (\Exception $e) {
                $this->assertNotSame('', $e->getMessage());
            }
        }

        // Test that legitimate regex patterns still work correctly
        $legitimatePatterns = [
            'target',      // Should match "target"
            '^target',     // Should match "target" (anchored)
            'other',       // Should match "other"
        ];

        foreach ($legitimatePatterns as $pattern) {
            try {
                $results = $database->find($collectionName, [
                    Query::regex('text', $pattern),
                ]);

                // Verify each result actually matches
                foreach ($results as $doc) {
                    $text = $doc->getAttribute('text');
                    $this->assertIsString($text);
                    $matches = @preg_match('/'.str_replace('/', '\/', $pattern).'/', $text);
                    if ($matches !== false) {
                        $this->assertEquals(
                            1,
                            $matches,
                            "Document '{$text}' should match pattern '{$pattern}'"
                        );
                    }
                }
            } catch (\Exception $e) {
                $this->fail("Legitimate pattern '{$pattern}' should not throw exception: ".$e->getMessage());
            }
        }

        // Cleanup
        $database->deleteCollection($collectionName);
    }

    /**
     * Test ReDoS (Regular Expression Denial of Service) with timeout protection
     * This test verifies that ReDoS patterns either timeout properly or complete quickly,
     * preventing denial of service attacks.
     */
    //    public function testRegexRedos(): void
    //    {
    //        /** @var Database $database */
    //        $database = static::getDatabase();
    //
    //        // Skip test if regex is not supported
    //        if (!$database->getAdapter()->supports(Capability::Regex)) {
    //            $this->expectNotToPerformAssertions();
    //            return;
    //        }
    //
    //        $collectionName = 'redosTimeoutTest';
    //        $database->createCollection($collectionName, permissions: [
    //            Permission::create(Role::any()),
    //            Permission::read(Role::any()),
    //            Permission::update(Role::any()),
    //            Permission::delete(Role::any()),
    //        ]);
    //
    //        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
    //            $this->assertEquals(true, $database->createAttribute($collectionName, Attribute::string(key: 'text', size: 1000, required: true)));
    //        }
    //
    //        // Create documents with strings designed to trigger ReDoS
    //        // These strings have many 'a's but end with 'c' instead of 'b'
    //        // This causes catastrophic backtracking with patterns like (a+)+b
    //        $redosStrings = [];
    //        for ($i = 15; $i <= 35; $i += 5) {
    //            $redosStrings[] = str_repeat('a', $i) . 'c';
    //        }
    //
    //        // Also add some normal strings
    //        $normalStrings = [
    //            'normal text',
    //            'another string',
    //            'test123',
    //            'valid data',
    //        ];
    //
    //        $documents = [];
    //        foreach ($redosStrings as $text) {
    //            $documents[] = new Document([
    //                '$permissions' => [
    //                    Permission::read(Role::any()),
    //                    Permission::create(Role::any()),
    //                    Permission::update(Role::any()),
    //                    Permission::delete(Role::any()),
    //                ],
    //                'text' => $text,
    //            ]);
    //        }
    //
    //        foreach ($normalStrings as $text) {
    //            $documents[] = new Document([
    //                '$permissions' => [
    //                    Permission::read(Role::any()),
    //                    Permission::create(Role::any()),
    //                    Permission::update(Role::any()),
    //                    Permission::delete(Role::any()),
    //                ],
    //                'text' => $text,
    //            ]);
    //        }
    //
    //        $database->createDocuments($collectionName, $documents);
    //
    //        // ReDoS patterns that cause exponential backtracking
    //        $redosPatterns = [
    //            '(a+)+b',      // Classic ReDoS: nested quantifiers
    //            '(a|a)*b',     // Alternation with quantifier
    //            '(a+)+$',      // Anchored pattern
    //            '(a*)*b',      // Nested star quantifiers
    //            '(a+)+b+',     // Multiple nested quantifiers
    //            '(.+)+b',      // Generic nested quantifiers
    //            '(.*)+b',      // Generic nested quantifiers
    //        ];
    //
    //        $supportsTimeout = ($database->getAdapter()->hasFeature(Feature\Timeouts::class));
    //
    //        if ($supportsTimeout) {
    //            $database->setTimeout(2000);
    //        }
    //
    //        foreach ($redosPatterns as $pattern) {
    //            $startTime = microtime(true);
    //
    //            try {
    //                $results = $database->find($collectionName, [
    //                    Query::regex('text', $pattern),
    //                ]);
    //                $elapsed = microtime(true) - $startTime;
    //                // If timeout is supported, the query should either:
    //                // 1. Complete quickly (< 3 seconds) if ReDoS is mitigated
    //                // 2. Throw TimeoutException if it takes too long
    //                if ($supportsTimeout) {
    //                    // If we got here without timeout, it should have completed quickly
    //                    $this->assertLessThan(
    //                        3.0,
    //                        $elapsed,
    //                        "Regex pattern '{$pattern}' should complete quickly or timeout. Took {$elapsed}s"
    //                    );
    //                } else {
    //                    // Without timeout support, we just check it doesn't hang forever
    //                    // Set a reasonable upper bound (15 seconds) for systems without timeout
    //                    $this->assertLessThan(
    //                        15.0,
    //                        $elapsed,
    //                        "Regex pattern '{$pattern}' should not cause excessive delay. Took {$elapsed}s"
    //                    );
    //                }
    //
    //                // Verify results: none of our ReDoS strings should match these patterns
    //                // (they all end with 'c', not 'b')
    //                foreach ($results as $doc) {
    //                    $text = $doc->getAttribute('text');
    //                    // If it matched, verify it's actually a valid match
    //                    $matches = @preg_match('/' . str_replace('/', '\/', $pattern) . '/', $text);
    //                    if ($matches !== false) {
    //                        $this->assertEquals(
    //                            1,
    //                            $matches,
    //                            "Document with text '{$text}' should actually match pattern '{$pattern}'"
    //                        );
    //                    }
    //                }
    //
    //            } catch (TimeoutException $e) {
    //                // Timeout is expected for ReDoS patterns if not properly mitigated
    //                $elapsed = microtime(true) - $startTime;
    //                $this->assertInstanceOf(
    //                    TimeoutException::class,
    //                    $e,
    //                    "Regex pattern '{$pattern}' should timeout if it causes ReDoS. Elapsed: {$elapsed}s"
    //                );
    //
    //                // Timeout should happen within reasonable time (not immediately, but not too late)
    //                // Fast timeouts are actually good - they mean the system is protecting itself quickly
    //                $this->assertGreaterThan(
    //                    0.05,
    //                    $elapsed,
    //                    "Timeout should occur after some minimal processing time"
    //                );
    //
    //                // Timeout should happen before the timeout limit (with some buffer)
    //                if ($supportsTimeout) {
    //                    $this->assertLessThan(
    //                        5.0,
    //                        $elapsed,
    //                        "Timeout should occur within reasonable time (before 5 seconds)"
    //                    );
    //                }
    //
    //            } catch (\Exception $e) {
    //                // Check if this is a query interruption/timeout from MySQL (error 1317)
    //                // MySQL sometimes throws "Query execution was interrupted" instead of TimeoutException
    //                $message = $e->getMessage();
    //                $isQueryInterrupted = false;
    //
    //                // Check message for interruption keywords
    //                if (strpos($message, 'Query execution was interrupted') !== false ||
    //                    strpos($message, 'interrupted') !== false) {
    //                    $isQueryInterrupted = true;
    //                }
    //
    //                // Check if it's a PDOException with error code 1317
    //                if ($e instanceof PDOException) {
    //                    $errorInfo = $e->errorInfo ?? [];
    //                    // Error 1317 is "Query execution was interrupted"
    //                    if (isset($errorInfo[1]) && $errorInfo[1] === 1317) {
    //                        $isQueryInterrupted = true;
    //                    }
    //                    // Also check SQLSTATE 70100
    //                    if ($e->getCode() === '70100') {
    //                        $isQueryInterrupted = true;
    //                    }
    //                }
    //
    //                if ($isQueryInterrupted) {
    //                    // This is effectively a timeout - MySQL interrupted the query
    //                    $elapsed = microtime(true) - $startTime;
    //                    $this->assertGreaterThan(
    //                        0.05,
    //                        $elapsed,
    //                        "Query interruption should occur after some minimal processing time"
    //                    );
    //                    // This is acceptable - the query was interrupted due to timeout
    //                    continue;
    //                }
    //
    //                // Other exceptions are unexpected
    //                $this->fail("Unexpected exception for pattern '{$pattern}': " . get_class($e) . " - " . $e->getMessage());
    //            }
    //        }
    //
    //        // Test with a pattern that should match quickly (not ReDoS)
    //        $safePattern = 'normal';
    //        $startTime = microtime(true);
    //        $results = $database->find($collectionName, [
    //            Query::regex('text', $safePattern),
    //        ]);
    //        $elapsed = microtime(true) - $startTime;
    //
    //        // Safe patterns should complete very quickly
    //        $this->assertLessThan(1.0, $elapsed, 'Safe regex pattern should complete quickly');
    //        $this->assertGreaterThan(0, count($results), 'Safe pattern should match some documents');
    //
    //        // Verify safe pattern results are correct
    //        foreach ($results as $doc) {
    //            $text = $doc->getAttribute('text');
    //            $this->assertStringContainsString('normal', $text, "Document '{$text}' should contain 'normal'");
    //        }
    //
    //        // Cleanup
    //        if ($supportsTimeout) {
    //            $database->clearTimeout();
    //        }
    //        $database->deleteCollection($collectionName);
    //    }

    public function testNonUtfChars(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::NonUtfCharacters)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('title', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'title', size: 128, required: true))->key);

        $nonUtfString = "Hello\x00World\xC3\x28\xFF\xFE\xA0Test\x00End";

        try {
            $database->createDocument(__FUNCTION__, new Document([
                'title' => $nonUtfString,
            ]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertTrue($e instanceof CharacterException);
        }

        /**
         * Convert to UTF-8 and replace invalid bytes with empty string
         */
        $nonUtfString = mb_convert_encoding($nonUtfString, 'UTF-8', 'UTF-8');

        /**
         * Remove null bytes
         */
        $nonUtfString = str_replace("\0", '', $nonUtfString);

        $document = $database->createDocument(__FUNCTION__, new Document([
            'title' => $nonUtfString,
        ]));

        $this->assertFalse($document->isEmpty());
        $this->assertEquals('HelloWorld?(???TestEnd', $document->getAttribute('title'));
    }

    public function testCreateDocumentNumericalId(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'numericalIds'));

        $this->assertSame('name', $database->createAttribute('numericalIds', Attribute::string(key: 'name', size: 128, required: true))->key);

        // Test creating a document with an entirely numerical ID
        $numericalIdDocument = $database->createDocument('numericalIds', new Document([
            '$id' => '123456789',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Test Document with Numerical ID',
        ]));

        $this->assertNotSame('', $numericalIdDocument->getId());
        $this->assertEquals('123456789', $numericalIdDocument->getId());
        $this->assertEquals('Test Document with Numerical ID', $numericalIdDocument->getAttribute('name'));

        // Verify we can retrieve the document
        $retrievedDocument = $database->getDocument('numericalIds', '123456789');
        $this->assertNotSame('', $retrievedDocument->getId());
        $this->assertEquals('123456789', $retrievedDocument->getId());
        $this->assertEquals('Test Document with Numerical ID', $retrievedDocument->getAttribute('name'));
    }

    public function testSkipPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::integer(key: 'number'));

        $data = [];
        for ($i = 1; $i <= 10; $i++) {
            $data[] = [
                '$id' => "$i",
                'number' => $i,
            ];
        }

        $documents = array_map(fn ($d) => new Document($d), $data);

        $results = [];
        $count = $database->createDocuments(__FUNCTION__, $documents, onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals($count, \count($results));
        $this->assertEquals(10, \count($results));

        /**
         * Update 1 row
         */
        $data[\array_key_last($data)]['number'] = 100;

        /**
         * Add 1 row
         */
        $data[] = [
            '$id' => "101",
            'number' => 101,
        ];

        $documents = array_map(fn ($d) => new Document($d), $data);

        $this->getDatabase()->getAuthorization()->disable();

        $results = [];
        $count = $database->upsertDocuments(
            __FUNCTION__,
            $documents,
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->getDatabase()->getAuthorization()->reset();

        $this->assertEquals(2, \count($results));
        $this->assertEquals(2, $count);

        foreach ($results as $result) {
            $this->assertArrayHasKey('$permissions', $result);
            $this->assertEquals([], $result->getAttribute('$permissions'));
        }
    }

    public function testUpsertDocumentsAttributeMismatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'first', size: 128, required: true));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'last', size: 128));

        $existingDocument = $database->createDocument(__FUNCTION__, new Document([
            '$id' => 'first',
            'first' => 'first',
            'last' => 'last',
        ]));

        $newDocument = new Document([
            '$id' => 'second',
            'first' => 'second',
        ]);

        // Ensure missing optionals on new document is allowed
        $docs = $database->upsertDocuments(__FUNCTION__, [
            $existingDocument->setAttribute('first', 'updated'),
            $newDocument,
        ]);

        $this->assertEquals(2, $docs);
        $this->assertEquals('updated', $existingDocument->getAttribute('first'));
        $this->assertEquals('last', $existingDocument->getAttribute('last'));
        $this->assertEquals('second', $newDocument->getAttribute('first'));
        $this->assertEquals('', $newDocument->getAttribute('last'));

        // Ensure missing optionals on existing document is allowed
        $docs = $database->upsertDocuments(__FUNCTION__, [
            $existingDocument
                ->setAttribute('first', 'first')
                ->removeAttribute('last'),
            $newDocument
                ->setAttribute('last', 'last')
        ]);

        $this->assertEquals(2, $docs);
        $this->assertEquals('first', $existingDocument->getAttribute('first'));
        $this->assertEquals('last', $existingDocument->getAttribute('last'));
        $this->assertEquals('second', $newDocument->getAttribute('first'));
        $this->assertEquals('last', $newDocument->getAttribute('last'));

        // Ensure set null on existing document is allowed
        $docs = $database->upsertDocuments(__FUNCTION__, [
            $existingDocument
                ->setAttribute('first', 'first')
                ->setAttribute('last', null),
            $newDocument
                ->setAttribute('last', 'last')
        ]);

        $this->assertEquals(1, $docs);
        $this->assertEquals('first', $existingDocument->getAttribute('first'));
        $this->assertEquals(null, $existingDocument->getAttribute('last'));
        $this->assertEquals('second', $newDocument->getAttribute('first'));
        $this->assertEquals('last', $newDocument->getAttribute('last'));

        $doc3 = new Document([
            '$id' => 'third',
            'last' => 'last',
            'first' => 'third',
        ]);

        $doc4 = new Document([
            '$id' => 'fourth',
            'first' => 'fourth',
            'last' => 'last',
        ]);

        // Ensure mismatch of attribute orders is allowed
        $docs = $database->upsertDocuments(__FUNCTION__, [
            $doc3,
            $doc4
        ]);

        $this->assertEquals(2, $docs);
        $this->assertEquals('third', $doc3->getAttribute('first'));
        $this->assertEquals('last', $doc3->getAttribute('last'));
        $this->assertEquals('fourth', $doc4->getAttribute('first'));
        $this->assertEquals('last', $doc4->getAttribute('last'));

        $doc3 = $database->getDocument(__FUNCTION__, 'third');
        $doc4 = $database->getDocument(__FUNCTION__, 'fourth');

        $this->assertEquals('third', $doc3->getAttribute('first'));
        $this->assertEquals('last', $doc3->getAttribute('last'));
        $this->assertEquals('fourth', $doc4->getAttribute('first'));
        $this->assertEquals('last', $doc4->getAttribute('last'));
    }

    public function testUpsertKeepsStoredRequired(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'source', size: 128, required: true));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'name', size: 128, required: true));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'milestones', size: 128));

        $database->createDocument(__FUNCTION__, new Document([
            '$id' => 'existing',
            'source' => 'github',
            'name' => 'Existing',
            'milestones' => 'none',
        ]));

        $count = $database->upsertDocuments(__FUNCTION__, [
            new Document([
                '$id' => 'existing',
                'milestones' => 'first',
            ]),
            new Document([
                '$id' => 'created',
                'source' => 'gitlab',
                'name' => 'Created',
            ]),
        ]);

        $this->assertSame(2, $count);

        $existing = $database->getDocument(__FUNCTION__, 'existing');
        $this->assertSame('github', $existing->getAttribute('source'));
        $this->assertSame('Existing', $existing->getAttribute('name'));
        $this->assertSame('first', $existing->getAttribute('milestones'));

        $created = $database->getDocument(__FUNCTION__, 'created');
        $this->assertSame('gitlab', $created->getAttribute('source'));
        $this->assertSame('Created', $created->getAttribute('name'));

        $database->upsertDocument(__FUNCTION__, new Document([
            '$id' => 'existing',
            'name' => 'Renamed',
        ]));

        $existing = $database->getDocument(__FUNCTION__, 'existing');
        $this->assertSame('github', $existing->getAttribute('source'));
        $this->assertSame('Renamed', $existing->getAttribute('name'));
        $this->assertSame('first', $existing->getAttribute('milestones'));

        $count = $database->upsertDocuments(__FUNCTION__, [
            new Document([
                '$id' => 'existing',
                'name' => 'Renamed',
            ]),
        ]);

        $this->assertSame(0, $count);
        $this->assertSame($existing->getUpdatedAt(), $database->getDocument(__FUNCTION__, 'existing')->getUpdatedAt());

        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            return;
        }

        try {
            $database->upsertDocuments(__FUNCTION__, [
                new Document([
                    '$id' => 'missing',
                    'milestones' => 'first',
                ]),
            ]);
            $this->fail('Upserting a new document without its required attributes should throw');
        } catch (StructureException $e) {
            $this->assertStringContainsString('Missing required attribute', $e->getMessage());
        }

        $this->assertTrue($database->getDocument(__FUNCTION__, 'missing')->isEmpty());
    }

    public function testUpsertIdOnlyNewRequired(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)
            || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Requires upsert and defined attributes');
        }

        $collection = 'upsert_idonly_required';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        try {
            $database->createAttribute($collection, Attribute::integer(key: 'count', required: true));

            try {
                $database->upsertDocuments($collection, [new Document(['$id' => 'missing'])]);
                $this->fail('A new ID-only document must be validated against required attributes');
            } catch (StructureException $e) {
                $this->assertStringContainsString('Missing required attribute', $e->getMessage());
            }

            $this->assertTrue($database->getDocument($collection, 'missing')->isEmpty());
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testUpsertIdOnlyMixedRollback(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)
            || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Requires upsert and defined attributes');
        }

        $collection = 'upsert_idonly_mixed';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        try {
            $database->createAttribute($collection, Attribute::integer(key: 'count', required: true));
            $database->createDocument($collection, new Document(['$id' => 'existing', 'count' => 10]));

            try {
                $database->upsertDocuments($collection, [
                    new Document(['$id' => 'existing', 'count' => 99]),
                    new Document(['$id' => 'valid-new', 'count' => 50]),
                    new Document(['$id' => 'invalid-new']),
                ]);
                $this->fail('A missing required attribute must reject the mixed batch');
            } catch (StructureException $e) {
                $this->assertStringContainsString('Missing required attribute', $e->getMessage());
            }

            $this->assertSame(10, $database->getDocument($collection, 'existing')->getAttribute('count'));
            $this->assertTrue($database->getDocument($collection, 'valid-new')->isEmpty());
            $this->assertTrue($database->getDocument($collection, 'invalid-new')->isEmpty());
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testUpsertIdOnlyDefault(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)
            || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Requires upsert and defined attributes');
        }

        $collection = 'upsert_idonly_default';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        try {
            $database->createAttribute($collection, Attribute::integer(key: 'count', default: 7));

            $this->assertSame(1, $database->upsertDocuments($collection, [
                new Document(['$id' => 'new']),
            ]));
            $this->assertSame(7, $database->getDocument($collection, 'new')->getAttribute('count'));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testUpsertIdOnlyExistingNoop(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)
            || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Requires upsert and defined attributes');
        }

        $collection = 'upsert_idonly_existing';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        try {
            $database->createAttribute($collection, Attribute::integer(key: 'count', required: true));
            $existing = $database->createDocument($collection, new Document(['$id' => 'existing', 'count' => 10]));

            $this->assertSame(0, $database->upsertDocuments($collection, [
                new Document(['$id' => 'existing']),
            ]));
            $stored = $database->getDocument($collection, 'existing');
            $this->assertSame(10, $stored->getAttribute('count'));
            $this->assertSame($existing->getUpdatedAt(), $stored->getUpdatedAt());
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testUpsertDocumentsNoop(): void
    {
        if (!($this->getDatabase()->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->getDatabase()->createCollection(Collection::create(id: __FUNCTION__));
        $this->getDatabase()->createAttribute(__FUNCTION__, Attribute::string(key: 'string', size: 128, required: true));

        $document = new Document([
            '$id' => 'first',
            'string' => 'text📝',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]);

        $count = $this->getDatabase()->upsertDocuments(__FUNCTION__, [$document]);
        $this->assertEquals(1, $count);

        // No changes, should return 0
        $count = $this->getDatabase()->upsertDocuments(__FUNCTION__, [$document]);
        $this->assertEquals(0, $count);
    }

    public function testUpsertStoresANewDocumentWhoseValuesAreAllEmpty(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'upsertEmptyValues';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute($collection, Attribute::integer(key: 'count'));
        $database->createAttribute($collection, Attribute::string(key: 'label', size: 16));

        foreach (['zero' => ['count' => 0], 'blank' => ['label' => ''], 'null' => ['count' => null], 'bare' => []] as $id => $values) {
            $single = new Document(['$id' => $id, ...$values]);
            $this->assertSame($id, $database->upsertDocument($collection, $single)->getId());

            $batched = new Document(['$id' => $id . 'Batched', ...$values]);
            $this->assertSame(1, $database->upsertDocuments($collection, [$batched]), $id);

            foreach ([$single, $batched] as $document) {
                $stored = $database->getDocument($collection, $document->getId());
                $this->assertSame($document->getId(), $stored->getId());
                foreach ($values as $key => $value) {
                    $this->assertSame($value, $stored->getAttribute($key));
                }
                $this->assertSame(0, $database->upsertDocuments($collection, [$document]), 'The same values again change nothing');
            }
        }

        $this->assertSame(2, $database->upsertDocuments($collection, [
            new Document(['$id' => 'new', 'count' => 0]),
            new Document(['$id' => 'zero', 'count' => 0]),
            new Document(['$id' => 'blank', 'label' => 'filled']),
        ]), 'The new and the changed document count, the unchanged one does not');

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            return;
        }

        $database->createCollection(Collection::create(id: $collection . 'Required', permissions: [Permission::create(Role::any())], documentSecurity: false));
        $database->createAttribute($collection . 'Required', Attribute::string(key: 'label', size: 16, required: true));

        $this->expectException(StructureException::class);
        $database->upsertDocument($collection . 'Required', new Document(['$id' => 'incomplete']));
    }

    public function testUpsertDocumentsNoopStillRequiresPermission(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $auth = $database->getAuthorization();
        $collection = 'upsertNoopPermission';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
        ], documentSecurity: true));
        $database->createAttribute($collection, Attribute::string(key: 'secret', size: 128, required: true));

        $document = new Document([
            '$id' => 'private',
            'secret' => 'hunter2',
            '$permissions' => [
                Permission::read(Role::user('owner')),
                Permission::update(Role::user('owner')),
            ],
        ]);
        $database->upsertDocuments($collection, [$document]);
        $updatedAt = $auth->skip(fn () => $database->getDocument($collection, 'private'))->getUpdatedAt();

        try {
            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
            $auth->addRole(Role::user('intruder')->toString());

            // An unchanged copy must be refused like any other payload, or the refusal tells a guess apart
            foreach (['hunter2', 'guess'] as $secret) {
                try {
                    $database->upsertDocuments($collection, [new Document([
                        '$id' => 'private',
                        'secret' => $secret,
                        '$permissions' => $document->getPermissions(),
                    ])]);
                    $this->fail('An upsert of a document the caller cannot update must be refused, changed or not');
                } catch (AuthorizationException) {
                }
            }

            $this->assertSame($updatedAt, $auth->skip(fn () => $database->getDocument($collection, 'private'))->getUpdatedAt(), 'A refused upsert must not touch the document');

            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
            $auth->addRole(Role::user('owner')->toString());

            $this->assertSame(0, $database->upsertDocuments($collection, [$document]), 'The owner\'s unchanged upsert is still a no-op');
        } finally {
            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
        }
    }

    public function testUpsertDocumentsReadsStoredRowsInOneBatch(): void
    {
        $shared = $this->getDatabase();
        $adapter = $shared->getAdapter();

        if (! $adapter->hasFeature(Feature\Upserts::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        if (! $adapter->hasFeature(Feature\RawQuery::class)) {
            // The statements an adapter issues are only counted in the SQL base,
            // so there is no boundary to measure here. The batching itself lives
            // in Database::upsertDocuments, which every adapter runs,
            // so the SQL lanes cover the regression for all of them.
            $this->markTestSkipped($adapter::class.' issues no countable statements.');
        }

        // A cache-free handle on the same adapter: the stats workers upsert rows
        // no request has read, so every stored row is a real read for them.
        $database = new Database($adapter, new Cache(new NoneCacheAdapter()));
        $database->setAuthorization($shared->getAuthorization());

        $collection = 'upsert_batch_read';
        $database->createCollection(Collection::create(id: $collection));
        $database->createAttribute($collection, Attribute::integer(key: 'value', required: true));

        $documents = [];
        for ($index = 0; $index < 20; $index++) {
            $documents[] = new Document([
                '$id' => 'document'.$index,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                ],
                'value' => $index,
            ]);
        }

        $this->assertEquals(count($documents), $database->upsertDocuments($collection, $documents));

        foreach ($documents as $index => $document) {
            $document->setAttribute('value', $index + 100);
        }

        $profiler = $database->setProfiling(true)->getProfiler();
        $this->assertNotNull($profiler);

        try {
            $profiler->reset();
            $updated = $database->upsertDocuments($collection, $documents);
        } finally {
            $database->setProfiling(false);
        }

        $table = $database->getNamespace().'_'.$collection;
        $reads = 0;
        foreach ($profiler->getLogs() as $log) {
            if (\str_starts_with(\ltrim($log->query), 'SELECT') && \str_contains($log->query, $table)) {
                $reads++;
            }
        }

        $this->assertSame(count($documents), $updated);
        $this->assertGreaterThan(
            0,
            $reads,
            'The upsert issued no read against '.$table.' at all, so the bound below would hold vacuously',
        );
        $this->assertLessThan(
            count($documents),
            $reads,
            \sprintf(
                'Upserting %d documents issued %d reads against %s: the stored rows are being read one document at a time.',
                count($documents),
                $reads,
                $table,
            ),
        );

        foreach ($documents as $index => $document) {
            $this->assertEquals($index + 100, $database->getDocument($collection, $document->getId())->getAttribute('value'));
        }
    }

    public function testUpsertRefusesAnotherDocumentsUniqueValue(): void
    {
        $db = $this->getDatabase();
        if (! $db->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'upsertUnique';
        $db->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'slug', size: 64), Attribute::integer(key: 'num')],
            indexes: [Index::unique(key: 'slugUnique', attributes: ['slug'], lengths: [64])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any())],
            documentSecurity: true,
        ));
        $row = fn (string $id, string $slug, int $num): Document => new Document([
            '$id' => $id,
            '$permissions' => [Permission::read(Role::user($id))],
            'slug' => $slug,
            'num' => $num,
        ]);
        $db->createDocuments($collection, [$row('first', 'a', 1), $row('third', 'c', 3)]);
        $rows = fn (): array => \array_map(
            static fn (Document $document): array => [$document->getId(), $document->getPermissions(), $document->getAttribute('slug'), $document->getAttribute('num')],
            $db->find($collection, [Query::orderAsc('slug')]),
        );
        $before = $rows();

        $attempts = [
            'a new document' => fn (): mixed => $db->upsertDocument($collection, $row('second', 'a', 2)),
            'a stored document' => fn (): mixed => $db->upsertDocument($collection, $row('third', 'a', 2)),
            'a batch' => fn (): mixed => $db->upsertDocuments($collection, [$row('fourth', 'd', 4), $row('second', 'a', 2)]),
            'an increase' => fn (): mixed => $db->upsertDocuments($collection, [$row('second', 'a', 2)], increase: 'num'),
            'an operator' => fn (): mixed => $db->upsertDocument($collection, $row('second', 'a', 2)->setAttribute('num', Operator::increment(2))),
        ];
        foreach ($attempts as $attempt => $upsert) {
            try {
                $upsert();
                $this->fail("{$attempt} took another document's unique value");
            } catch (DatabaseException $e) {
                $this->assertInstanceOf(UniqueException::class, $e, $attempt);
            }
            $this->assertSame($before, $rows(), $attempt);
        }

        $this->assertSame(2, $db->upsertDocuments($collection, [$row('third', 'c', 30), $row('fourth', 'd', 4)]));
        $this->assertSame(30, $db->getDocument($collection, 'third')->getAttribute('num'));
        $this->assertSame('a', $db->getDocument($collection, 'first')->getAttribute('slug'));
    }

    public function testRawQueryKeepsItsOwnSubqueryError(): void
    {
        $adapter = $this->getDatabase()->getAdapter();
        if (! $adapter instanceof MariaDB) {
            $this->expectNotToPerformAssertions();

            return;
        }

        try {
            $adapter->rawQuery('SELECT (SELECT 1 UNION ALL SELECT 2)');
            $this->fail('A subquery of two rows was accepted');
        } catch (Throwable $e) {
            $this->assertInstanceOf(PDOException::class, $e);
            $this->assertSame(1242, $e->errorInfo[1] ?? null);
        }
    }

    public function testUpsertDuplicateIds(): void
    {
        $db = $this->getDatabase();
        if (!($db->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $db->createCollection(Collection::create(id: __FUNCTION__));
        $db->createAttribute(__FUNCTION__, Attribute::integer(key: 'num', required: true));

        $doc1 = new Document(['$id' => 'dup', 'num' => 1]);
        $doc2 = new Document(['$id' => 'dup', 'num' => 2]);

        try {
            $db->upsertDocuments(__FUNCTION__, [$doc1, $doc2]);
            $this->fail('Failed to throw exception');
        } catch (\Throwable $e) {
            $this->assertInstanceOf(DuplicateException::class, $e, $e->getMessage());
        }
    }

    public function testPreserveSequenceUpsert(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!($database->getAdapter()->hasFeature(Feature\Upserts::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collectionName = 'preserve_sequence_upsert';

        $database->createCollection(Collection::create(id: $collectionName));

        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $database->createAttribute($collectionName, Attribute::string(key: 'name', size: 128, required: true));
        }

        // Create initial documents
        $doc1 = $database->createDocument($collectionName, new Document([
            '$id' => 'doc1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Alice',
        ]));

        $doc2 = $database->createDocument($collectionName, new Document([
            '$id' => 'doc2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Bob',
        ]));

        $originalSeq1 = $doc1->getSequence();
        $originalSeq2 = $doc2->getSequence();

        $this->assertNotEmpty($originalSeq1);
        $this->assertNotEmpty($originalSeq2);

        // Test: Without preserveSequence (default), $sequence should be ignored
        $database->setPreserveSequence(false);

        $database->upsertDocuments($collectionName, [
            new Document([
                '$id' => 'doc1',
                '$sequence' => 999, // Try to set a different sequence
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                ],
                'name' => 'Alice Updated',
            ]),
        ]);

        $doc1Updated = $database->getDocument($collectionName, 'doc1');
        $this->assertEquals('Alice Updated', $doc1Updated->getAttribute('name'));
        $this->assertEquals($originalSeq1, $doc1Updated->getSequence()); // Sequence unchanged

        // Test: With preserveSequence=true, $sequence from document should be used
        $database->setPreserveSequence(true);

        $database->upsertDocuments($collectionName, [
            new Document([
                '$id' => 'doc2',
                '$sequence' => $originalSeq2, // Keep original sequence
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                ],
                'name' => 'Bob Updated',
            ]),
        ]);

        $doc2Updated = $database->getDocument($collectionName, 'doc2');
        $this->assertEquals('Bob Updated', $doc2Updated->getAttribute('name'));
        $this->assertEquals($originalSeq2, $doc2Updated->getSequence()); // Sequence preserved

        // Test: withPreserveSequence helper
        $database->setPreserveSequence(false);

        $doc1 = $database->getDocument($collectionName, 'doc1');
        $currentSeq1 = $doc1->getSequence();

        $database->withPreserveSequence(true, function () use ($database, $collectionName, $currentSeq1) {
            $database->upsertDocuments($collectionName, [
                new Document([
                    '$id' => 'doc1',
                    '$sequence' => $currentSeq1,
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Alice Final',
                ]),
            ]);
        });

        $doc1Final = $database->getDocument($collectionName, 'doc1');
        $this->assertEquals('Alice Final', $doc1Final->getAttribute('name'));
        $this->assertEquals($currentSeq1, $doc1Final->getSequence());

        // Verify flag was reset after withPreserveSequence
        $this->assertFalse($database->isPreservingSequence());

        // Test: With preserveSequence=true, invalid $sequence should throw error (SQL adapters only)
        $database->setPreserveSequence(true);

        try {
            $database->upsertDocuments($collectionName, [
                new Document([
                    '$id' => 'doc1',
                    '$sequence' => 'abc', // Invalid sequence value
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Alice Invalid',
                ]),
            ]);
            // Schemaless adapters may not validate sequence type, so only fail for schemaful
            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $this->fail('Expected StructureException for invalid sequence');
            }
        } catch (Throwable $e) {
            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $this->assertInstanceOf(StructureException::class, $e);
                $this->assertStringContainsString('sequence', $e->getMessage());
            }
        }

        $database->setPreserveSequence(false);
        $database->deleteCollection($collectionName);
    }

    public function testRespectNulls(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'documents_nulls'));

        $this->assertSame('string', $database->createAttribute('documents_nulls', Attribute::string(key: 'string', size: 128))->key);
        $this->assertSame('integer', $database->createAttribute('documents_nulls', Attribute::integer(key: 'integer'))->key);
        $this->assertSame('bigint', $database->createAttribute('documents_nulls', Attribute::integer(key: 'bigint', width: IntegerWidth::Bits64))->key);
        $this->assertSame('float', $database->createAttribute('documents_nulls', Attribute::double(key: 'float'))->key);
        $this->assertSame('boolean', $database->createAttribute('documents_nulls', Attribute::boolean(key: 'boolean'))->key);

        $document = $database->createDocument('documents_nulls', new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::read(Role::user('1')),
                Permission::read(Role::user('2')),
                Permission::create(Role::any()),
                Permission::create(Role::user('1x')),
                Permission::create(Role::user('2x')),
                Permission::update(Role::any()),
                Permission::update(Role::user('1x')),
                Permission::update(Role::user('2x')),
                Permission::delete(Role::any()),
                Permission::delete(Role::user('1x')),
                Permission::delete(Role::user('2x')),
            ],
        ]));

        $this->assertNotEmpty($document->getId());
        $this->assertNull($document->getAttribute('string'));
        $this->assertNull($document->getAttribute('integer'));
        $this->assertNull($document->getAttribute('bigint'));
        $this->assertNull($document->getAttribute('float'));
        $this->assertNull($document->getAttribute('boolean'));
    }

    public function testCreateDocumentDefaults(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'defaults'));

        $this->assertSame('string', $database->createAttribute('defaults', Attribute::string(key: 'string', size: 128, default: 'default'))->key);
        $this->assertSame('integer', $database->createAttribute('defaults', Attribute::integer(key: 'integer', default: 1))->key);
        $this->assertSame('float', $database->createAttribute('defaults', Attribute::double(key: 'float', default: 1.5))->key);
        $this->assertSame('boolean', $database->createAttribute('defaults', Attribute::boolean(key: 'boolean', default: true))->key);
        $this->assertSame('colors', $database->createAttribute('defaults', Attribute::string(key: 'colors', size: 32, default: ['red', 'green', 'blue'], array: true))->key);
        $this->assertSame('datetime', $database->createAttribute('defaults', Attribute::datetime(key: 'datetime', default: '2000-06-12T14:12:55.000+00:00'))->key);

        $document = $database->createDocument('defaults', new Document([
            'string' => null,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]));

        $document2 = $database->getDocument('defaults', $document->getId());
        $this->assertCount(4, $document2->getPermissions());
        $this->assertEquals('read("any")', $document2->getPermissions()[0]);
        $this->assertEquals('create("any")', $document2->getPermissions()[1]);
        $this->assertEquals('update("any")', $document2->getPermissions()[2]);
        $this->assertEquals('delete("any")', $document2->getPermissions()[3]);

        $this->assertNotEmpty($document->getId());
        $this->assertIsString($document->getAttribute('string'));
        $this->assertEquals('default', $document->getAttribute('string'));
        $this->assertIsInt($document->getAttribute('integer'));
        $this->assertEquals(1, $document->getAttribute('integer'));
        $this->assertIsFloat($document->getAttribute('float'));
        $this->assertEquals(1.5, $document->getAttribute('float'));
        $this->assertIsArray($document->getAttribute('colors'));
        $this->assertCount(3, $document->getAttribute('colors'));
        $this->assertEquals('red', $document->getAttribute('colors')[0]);
        $this->assertEquals('green', $document->getAttribute('colors')[1]);
        $this->assertEquals('blue', $document->getAttribute('colors')[2]);
        $this->assertEquals('2000-06-12T14:12:55.000+00:00', $document->getAttribute('datetime'));

        // cleanup collection
        $database->deleteCollection('defaults');
    }

    public function testIncreaseDecrease(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $this->getIncDecCollection();
        $database->createCollection(Collection::create(id: $collection));

        $this->assertSame('increase', $database->createAttribute($collection, Attribute::integer(key: 'increase', required: true))->key);
        $this->assertSame('decrease', $database->createAttribute($collection, Attribute::integer(key: 'decrease', required: true))->key);
        $this->assertSame('increase_text', $database->createAttribute($collection, Attribute::string(key: 'increase_text', required: true))->key);
        $this->assertSame('increase_float', $database->createAttribute($collection, Attribute::double(key: 'increase_float', required: true))->key);
        $this->assertSame('sizes', $database->createAttribute($collection, Attribute::integer(key: 'sizes', width: IntegerWidth::Bits64, array: true))->key);

        $document = $database->createDocument($collection, new Document([
            'increase' => 100,
            'decrease' => 100,
            'increase_float' => 100,
            'increase_text' => 'some text',
            'sizes' => [10, 20, 30],
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ]
        ]));

        $updatedAt = $document->getUpdatedAt();

        $doc = $database->increaseDocumentAttribute($collection, $document->getId(), 'increase', 1, 101);
        $this->assertEquals(101, $doc->getAttribute('increase'));

        $document = $database->getDocument($collection, $document->getId());
        $this->assertEquals(101, $document->getAttribute('increase'));
        $this->assertNotEquals($updatedAt, $document->getUpdatedAt());

        $doc = $database->decreaseDocumentAttribute($collection, $document->getId(), 'decrease', 1, 98);
        $this->assertEquals(99, $doc->getAttribute('decrease'));
        $document = $database->getDocument($collection, $document->getId());
        $this->assertEquals(99, $document->getAttribute('decrease'));

        $doc = $database->increaseDocumentAttribute($collection, $document->getId(), 'increase_float', 5.5, 110);
        $this->assertEquals(105.5, $doc->getAttribute('increase_float'));
        $document = $database->getDocument($collection, $document->getId());
        $this->assertEquals(105.5, $document->getAttribute('increase_float'));

        $doc = $database->decreaseDocumentAttribute($collection, $document->getId(), 'increase_float', 1.1, 100);
        $this->assertEquals(104.4, $doc->getAttribute('increase_float'));
        $document = $database->getDocument($collection, $document->getId());
        $this->assertEquals(104.4, $document->getAttribute('increase_float'));

        self::$incDecFixtureInit = true;
        self::$incDecFixtureDoc = $document;
    }

    public function testIncreaseLimitMax(): void
    {
        $document = $this->initIncreaseDecreaseFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->expectException(Exception::class);
        $this->assertEquals(true, $database->increaseDocumentAttribute($this->getIncDecCollection(), $document->getId(), 'increase', 10.5, 102.4));
    }
    public function testDecreaseLimitMin(): void
    {
        $document = $this->initIncreaseDecreaseFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->decreaseDocumentAttribute(
                $this->getIncDecCollection(),
                $document->getId(),
                'decrease',
                10,
                99
            );
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertInstanceOf(LimitException::class, $e);
        }

        try {
            $database->decreaseDocumentAttribute(
                $this->getIncDecCollection(),
                $document->getId(),
                'decrease',
                1000,
                0
            );
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertInstanceOf(LimitException::class, $e);
        }
    }
    public function testIncreaseTextAttribute(): void
    {
        $document = $this->initIncreaseDecreaseFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $this->assertEquals(false, $database->increaseDocumentAttribute($this->getIncDecCollection(), $document->getId(), 'increase_text'));
            $this->fail('Expected TypeException not thrown');
        } catch (Exception $e) {
            $this->assertInstanceOf(TypeException::class, $e, $e->getMessage());
        }
    }
    public function testIncreaseArrayAttribute(): void
    {
        $document = $this->initIncreaseDecreaseFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $this->assertEquals(false, $database->increaseDocumentAttribute($this->getIncDecCollection(), $document->getId(), 'sizes'));
            $this->fail('Expected TypeException not thrown');
        } catch (Exception $e) {
            $this->assertInstanceOf(TypeException::class, $e);
        }
    }
    public function testIncreaseDecreasePreserveDates(): void
    {
        $document = $this->initIncreaseDecreaseFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->setPreserveDates(true);

        try {
            $before = $database->getDocument($this->getIncDecCollection(), $document->getId());
            $updatedAt = $before->getUpdatedAt();
            $increase = $before->getAttribute('increase');
            $decrease = $before->getAttribute('decrease');
            $this->assertIsNumeric($increase);
            $this->assertIsNumeric($decrease);

            $database->increaseDocumentAttribute($this->getIncDecCollection(), $document->getId(), 'increase', 1);

            $after = $database->getDocument($this->getIncDecCollection(), $document->getId());
            $this->assertSame($increase + 1, $after->getAttribute('increase'));
            $this->assertSame($updatedAt, $after->getUpdatedAt());

            $database->decreaseDocumentAttribute($this->getIncDecCollection(), $document->getId(), 'decrease', 1);

            $after = $database->getDocument($this->getIncDecCollection(), $document->getId());
            $this->assertSame($decrease - 1, $after->getAttribute('decrease'));
            $this->assertSame($updatedAt, $after->getUpdatedAt());
        } finally {
            $database->setPreserveDates(false);
        }
    }
    public function testGetDocumentSelect(): void
    {
        $document = $this->initDocumentsFixture(__FUNCTION__);

        $documentId = $document->getId();

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument($document->getCollection(), $documentId, [
            Query::select(['string', 'integer_signed']),
        ]);

        $this->assertFalse($document->isEmpty());
        $this->assertIsString($document->getAttribute('string'));
        $this->assertSame('text📝', $document->getAttribute('string'));
        $this->assertIsInt($document->getAttribute('integer_signed'));
        $this->assertSame(-Database::MAX_INT, $document->getAttribute('integer_signed'));
        $this->assertArrayNotHasKey('float', $document->getAttributes());
        $this->assertArrayNotHasKey('boolean', $document->getAttributes());
        $this->assertArrayNotHasKey('colors', $document->getAttributes());
        $this->assertArrayNotHasKey('with-dash', $document->getAttributes());
        $this->assertArrayHasKey('$id', $document);
        $this->assertArrayHasKey('$sequence', $document);
        $this->assertArrayHasKey('$createdAt', $document);
        $this->assertArrayHasKey('$updatedAt', $document);
        $this->assertArrayHasKey('$permissions', $document);
        $this->assertArrayHasKey('$collection', $document);

        $document = $database->getDocument($document->getCollection(), $documentId, [
            Query::select(['string', 'integer_signed', '$id']),
        ]);

        $this->assertArrayHasKey('$id', $document);
        $this->assertArrayHasKey('$sequence', $document);
        $this->assertArrayHasKey('$createdAt', $document);
        $this->assertArrayHasKey('$updatedAt', $document);
        $this->assertArrayHasKey('$permissions', $document);
        $this->assertArrayHasKey('$collection', $document);
        $this->assertArrayHasKey('string', $document);
        $this->assertArrayHasKey('integer_signed', $document);
        $this->assertArrayNotHasKey('float', $document);
    }

    public function testDocumentsFixturesCanBeIsolated(): void
    {
        $first = $this->initDocumentsFixture('fixtureIsolationFirst');
        $second = $this->initDocumentsFixture('fixtureIsolationSecond');
        $database = $this->getDatabase();

        $database->deleteDocument($first->getCollection(), $first->getId());

        $this->assertSame(true, $database->getDocument($first->getCollection(), $first->getId())->isEmpty());
        $document = $database->getDocument($second->getCollection(), $second->getId());
        $this->assertSame(false, $document->isEmpty());
        $this->assertSame(-Database::MAX_INT, $document->getAttribute('integer_signed'));
    }

    public function testFindOne(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->findOne($this->getMoviesCollection(), [
            Query::offset(2),
            Query::orderAsc('name')
        ]);

        $this->assertFalse($document->isEmpty());
        $this->assertEquals('Frozen', $document->getAttribute('name'));

        $document = $database->findOne($this->getMoviesCollection(), [
            Query::offset(10)
        ]);
        $this->assertTrue($document->isEmpty());
    }

    public function testFindBasicChecks(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->getDatabase()->getAuthorization()->removeRole('user:x');

        try {
            $documents = $database->find($this->getMoviesCollection());
            $movieDocuments = $documents;

            $this->assertEquals(5, count($documents));
            $this->assertNotEmpty($documents[0]->getId());
            $this->assertEquals($this->getMoviesCollection(), $documents[0]->getCollection());
            $this->assertEquals(['any', 'user:1', 'user:2'], $documents[0]->getPermissionsByType(PermissionType::Read));
            $this->assertEquals(['any', 'user:1x', 'user:2x'], $this->writeRoles($documents[0]));
            $this->assertEquals('Frozen', $documents[0]->getAttribute('name'));
            $this->assertEquals('Chris Buck & Jennifer Lee', $documents[0]->getAttribute('director'));
            $this->assertIsString($documents[0]->getAttribute('director'));
            $this->assertEquals(2013, $documents[0]->getAttribute('year'));
            $this->assertIsInt($documents[0]->getAttribute('year'));
            $this->assertEquals(39.50, $documents[0]->getAttribute('price'));
            $this->assertIsFloat($documents[0]->getAttribute('price'));
            $this->assertEquals(true, $documents[0]->getAttribute('active'));
            $this->assertIsBool($documents[0]->getAttribute('active'));
            $this->assertEquals(['animation', 'kids'], $documents[0]->getAttribute('genres'));
            $this->assertIsArray($documents[0]->getAttribute('genres'));
            $this->assertEquals('Works', $documents[0]->getAttribute('with-dash'));

            // Alphabetical order
            $sortedDocuments = $movieDocuments;
            \usort($sortedDocuments, function (Document $doc1, Document $doc2) {
                return strcmp($doc1->getId(), $doc2->getId());
            });

            $firstDocumentId = $sortedDocuments[0]->getId();
            $lastDocumentId = $sortedDocuments[\count($sortedDocuments) - 1]->getId();

            /**
             * Check $id: Notice, this orders ID names alphabetically, not by internal numeric ID
             */
            $documents = $database->find($this->getMoviesCollection(), [
                Query::limit(25),
                Query::offset(0),
                Query::orderDesc('$id'),
            ]);
            $this->assertEquals($lastDocumentId, $documents[0]->getId());
            $documents = $database->find($this->getMoviesCollection(), [
                Query::limit(25),
                Query::offset(0),
                Query::orderAsc('$id'),
            ]);
            $this->assertEquals($firstDocumentId, $documents[0]->getId());

            /**
             * Check internal numeric ID sorting
             */
            $documents = $database->find($this->getMoviesCollection(), [
                Query::limit(25),
                Query::offset(0),
                Query::orderDesc(''),
            ]);
            $this->assertEquals($movieDocuments[\count($movieDocuments) - 1]->getId(), $documents[0]->getId());
            $documents = $database->find($this->getMoviesCollection(), [
                Query::limit(25),
                Query::offset(0),
                Query::orderAsc(''),
            ]);
            $this->assertEquals($movieDocuments[0]->getId(), $documents[0]->getId());

        } finally {
            $this->getDatabase()->getAuthorization()->addRole('user:x');
        }
    }

    public function testFindAttributeNamedAfterInternalKey(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('collection', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'collection', size: 128))->key);

        $database->createDocument(__FUNCTION__, new Document([
            '$id' => Id::custom('clash'),
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'collection' => 'value',
        ]));

        $database->createDocument(__FUNCTION__, new Document([
            '$id' => Id::custom('clashNull'),
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'collection' => null,
        ]));

        $documents = $database->find(__FUNCTION__, [Query::orderAsc('$id')]);

        $this->assertCount(2, $documents);
        $this->assertEquals('value', $documents[0]->getAttribute('collection'));
        // getAttribute() reads a dropped key and a null value the same way
        $this->assertTrue($documents[1]->offsetExists('collection'));
    }

    public function testFindAttributeNamedAfterTenantKey(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->hasSharedTables()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('tenant', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'tenant', size: 128))->key);

        $database->createDocument(__FUNCTION__, new Document([
            '$id' => Id::custom('clash'),
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'tenant' => 'value',
        ]));

        // A select leaves _tenant out of the projection, so $tenant is null at decode
        $documents = $database->find(__FUNCTION__, [Query::select(['tenant'])]);

        $this->assertCount(1, $documents);
        $this->assertEquals('value', $documents[0]->getAttribute('tenant'));
    }

    public function testCreateDocumentReturnsTheCreatingTenantsDocument(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->hasSharedTables() || $database->isTenantPerDocument()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $originalTenant = $database->getTenant();
        $integerTenants = $database->getIdAttributeType() === ColumnType::Integer;
        $first = $integerTenants ? 41 : 'tenant_41';
        $second = $integerTenants ? 42 : 'tenant_42';
        $collection = 'tenant_ids_'.\substr(\uniqid(), -6);

        try {
            foreach ([$first, $second] as $tenant) {
                $database->setTenant($tenant);
                $database->createCollection(Collection::create(
                    id: $collection,
                    attributes: [
                        Attribute::string(key: 'email', size: 64, required: true),
                        Attribute::string(key: 'secret', size: 64, required: true),
                    ],
                    permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
                    documentSecurity: false,
                ));
            }

            $database->setTenant($first);
            $firstCreated = $database->createDocument($collection, new Document(['$id' => 'shared', 'email' => 'first@tenant', 'secret' => 'first']));
            $database->createDocuments($collection, [new Document(['$id' => 'batch', 'email' => 'first@tenant', 'secret' => 'first'])]);

            $database->setTenant($second);
            $secondCreated = $database->createDocument($collection, new Document(['$id' => 'shared', 'email' => 'second@tenant', 'secret' => 'second']));

            $this->assertSame((string) $second, (string) $secondCreated->getTenant());
            $this->assertSame('second@tenant', $secondCreated->getAttribute('email'));
            $this->assertSame('second', $secondCreated->getAttribute('secret'));

            $batch = [];
            $this->assertSame(1, $database->createDocuments(
                $collection,
                [new Document(['$id' => 'batch', 'email' => 'second@tenant', 'secret' => 'second'])],
                onNext: function (Document $document) use (&$batch): void {
                    $batch[] = $document;
                },
            ));
            $this->assertCount(1, $batch);
            $this->assertSame('second@tenant', $batch[0]->getAttribute('email'));

            $this->assertSame('second@tenant', $database->getDocument($collection, 'shared')->getAttribute('email'));
            $this->assertSame($secondCreated->getSequence(), $database->getDocument($collection, 'shared')->getSequence());
            $this->assertSame('second@tenant', $database->getDocument($collection, 'batch')->getAttribute('email'));
            $this->assertSame(2, $database->count($collection));

            $database->setTenant($first);
            $firstRead = $database->getDocument($collection, 'shared');
            $this->assertSame((string) $first, (string) $firstRead->getTenant());
            $this->assertSame('first@tenant', $firstRead->getAttribute('email'));
            $this->assertSame('first', $firstRead->getAttribute('secret'));
            $this->assertSame($firstCreated->getSequence(), $firstRead->getSequence());
            $this->assertSame('first@tenant', $database->getDocument($collection, 'batch')->getAttribute('email'));
            $this->assertSame(2, $database->count($collection));
        } finally {
            foreach ([$first, $second] as $tenant) {
                $database->setTenant($tenant);
                try {
                    $database->deleteCollection($collection);
                } catch (Throwable) {
                }
            }
            $database->setTenant($originalTenant);
        }
    }

    public function testFindCheckPermissions(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Check Permissions
         */
        $this->getDatabase()->getAuthorization()->addRole('user:x');
        $documents = $database->find($this->getMoviesCollection());

        $this->assertEquals(6, count($documents));
    }

    public function testFindStringQueryEqual(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * String condition
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('director', ['TBD']),
        ]);

        $this->assertEquals(2, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('director', ['']),
        ]);

        $this->assertEquals(0, count($documents));
    }

    public function testFindNotEqual(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Not Equal query
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEqual('director', 'TBD'),
        ]);

        $this->assertGreaterThan(0, count($documents));

        foreach ($documents as $document) {
            $this->assertTrue($document['director'] !== 'TBD');
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::notEqual('director', ''),
        ]);

        $total = $database->count($this->getMoviesCollection());

        $this->assertEquals($total, count($documents));
    }

    public function testFindBetween(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::between('price', 25.94, 25.99),
        ]);
        $this->assertEquals(2, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::between('price', 30, 35),
        ]);
        $this->assertEquals(0, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::between('$createdAt', '1975-12-06', '2050-12-06'),
        ]);
        $this->assertEquals(6, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::between('$updatedAt', '1975-12-06T07:08:49.733+02:00', '2050-02-05T10:15:21.825+00:00'),
        ]);
        $this->assertEquals(6, count($documents));
    }

    public function testFindMultipleConditions(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Multiple conditions
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('director', ['TBD']),
            Query::equal('year', [2026]),
        ]);

        $this->assertEquals(1, count($documents));

        /**
         * Multiple conditions and OR values
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('name', ['Frozen II', 'Captain Marvel']),
        ]);

        $this->assertEquals(2, count($documents));
        $this->assertEquals('Frozen II', $documents[0]['name']);
        $this->assertEquals('Captain Marvel', $documents[1]['name']);
    }

    public function testFindOrderBy(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('name')
        ]);

        $this->assertEquals(6, count($documents));
        $this->assertEquals('Frozen', $documents[0]['name']);
        $this->assertEquals('Frozen II', $documents[1]['name']);
        $this->assertEquals('Captain Marvel', $documents[2]['name']);
        $this->assertEquals('Captain America: The First Avenger', $documents[3]['name']);
        $this->assertEquals('Work in Progress', $documents[4]['name']);
        $this->assertEquals('Work in Progress 2', $documents[5]['name']);
    }

    public function testFindOrderByNatural(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY natural
         */
        $base = array_reverse($database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
        ]));
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc(''),
        ]);

        $this->assertEquals(6, count($documents));
        $this->assertEquals($base[0]['name'], $documents[0]['name']);
        $this->assertEquals($base[1]['name'], $documents[1]['name']);
        $this->assertEquals($base[2]['name'], $documents[2]['name']);
        $this->assertEquals($base[3]['name'], $documents[3]['name']);
        $this->assertEquals($base[4]['name'], $documents[4]['name']);
        $this->assertEquals($base[5]['name'], $documents[5]['name']);
    }

    public function testFindOrderByMultipleAttributes(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Multiple attributes
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderDesc('name')
        ]);

        $this->assertEquals(6, count($documents));
        $this->assertEquals('Frozen II', $documents[0]['name']);
        $this->assertEquals('Frozen', $documents[1]['name']);
        $this->assertEquals('Captain Marvel', $documents[2]['name']);
        $this->assertEquals('Captain America: The First Avenger', $documents[3]['name']);
        $this->assertEquals('Work in Progress 2', $documents[4]['name']);
        $this->assertEquals('Work in Progress', $documents[5]['name']);
    }

    public function testFindOrderByCursorAfter(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - After
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorAfter($movies[1])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[2]['name'], $documents[0]['name']);
        $this->assertEquals($movies[3]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorAfter($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[4]['name'], $documents[0]['name']);
        $this->assertEquals($movies[5]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorAfter($movies[4])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[5]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorAfter($movies[5])
        ]);
        $this->assertEmpty(count($documents));

        /**
         * Multiple order by, Test tie-break on year 2019
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::orderAsc('year'),
            Query::orderAsc('price'),
        ]);

        $this->assertEquals(6, count($movies));

        $this->assertEquals($movies[0]['name'], 'Captain America: The First Avenger');
        $this->assertEquals($movies[0]['year'], 2011);
        $this->assertEquals($movies[0]['price'], 25.94);

        $this->assertEquals($movies[1]['name'], 'Frozen');
        $this->assertEquals($movies[1]['year'], 2013);
        $this->assertEquals($movies[1]['price'], 39.5);

        $this->assertEquals($movies[2]['name'], 'Captain Marvel');
        $this->assertEquals($movies[2]['year'], 2019);
        $this->assertEquals($movies[2]['price'], 25.99);

        $this->assertEquals($movies[3]['name'], 'Frozen II');
        $this->assertEquals($movies[3]['year'], 2019);
        $this->assertEquals($movies[3]['price'], 39.5);

        $this->assertEquals($movies[4]['name'], 'Work in Progress');
        $this->assertEquals($movies[4]['year'], 2025);
        $this->assertEquals($movies[4]['price'], 0);

        $this->assertEquals($movies[5]['name'], 'Work in Progress 2');
        $this->assertEquals($movies[5]['year'], 2026);
        $this->assertEquals($movies[5]['price'], 0);

        $pos = 2;
        $documents = $database->find($this->getMoviesCollection(), [
            Query::orderAsc('year'),
            Query::orderAsc('price'),
            Query::cursorAfter($movies[$pos])
        ]);

        $this->assertEquals(3, count($documents));

        foreach ($documents as $i => $document) {
            $this->assertEquals($document['name'], $movies[$i + 1 + $pos]['name']);
            $this->assertEquals($document['price'], $movies[$i + 1 + $pos]['price']);
            $this->assertEquals($document['year'], $movies[$i + 1 + $pos]['year']);
        }
    }

    public function testFindOrderByCursorBefore(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Before
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorBefore($movies[5])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[3]['name'], $documents[0]['name']);
        $this->assertEquals($movies[4]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorBefore($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[1]['name'], $documents[0]['name']);
        $this->assertEquals($movies[2]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorBefore($movies[2])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);
        $this->assertEquals($movies[1]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorBefore($movies[1])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::cursorBefore($movies[0])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderByAfterNaturalOrder(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - After by natural order
         */
        $movies = array_reverse($database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
        ]));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorAfter($movies[1])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[2]['name'], $documents[0]['name']);
        $this->assertEquals($movies[3]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorAfter($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[4]['name'], $documents[0]['name']);
        $this->assertEquals($movies[5]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorAfter($movies[4])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[5]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorAfter($movies[5])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderByBeforeNaturalOrder(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Before by natural order
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc(''),
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorBefore($movies[5])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[3]['name'], $documents[0]['name']);
        $this->assertEquals($movies[4]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorBefore($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[1]['name'], $documents[0]['name']);
        $this->assertEquals($movies[2]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorBefore($movies[2])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);
        $this->assertEquals($movies[1]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorBefore($movies[1])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc(''),
            Query::cursorBefore($movies[0])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderBySingleAttributeAfter(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Single Attribute After
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc('year')
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorAfter($movies[1])
        ]);

        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[2]['name'], $documents[0]['name']);
        $this->assertEquals($movies[3]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorAfter($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[4]['name'], $documents[0]['name']);
        $this->assertEquals($movies[5]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorAfter($movies[4])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[5]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorAfter($movies[5])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderBySingleAttributeBefore(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Single Attribute Before
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc('year')
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorBefore($movies[5])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[3]['name'], $documents[0]['name']);
        $this->assertEquals($movies[4]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorBefore($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[1]['name'], $documents[0]['name']);
        $this->assertEquals($movies[2]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorBefore($movies[2])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);
        $this->assertEquals($movies[1]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorBefore($movies[1])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('year'),
            Query::cursorBefore($movies[0])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderByMultipleAttributeAfter(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Multiple Attribute After
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year')
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorAfter($movies[1])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[2]['name'], $documents[0]['name']);
        $this->assertEquals($movies[3]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorAfter($movies[3])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[4]['name'], $documents[0]['name']);
        $this->assertEquals($movies[5]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorAfter($movies[4])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[5]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorAfter($movies[5])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderByMultipleAttributeBefore(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY - Multiple Attribute Before
         */
        $movies = $database->find($this->getMoviesCollection(), [
            Query::limit(25),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year')
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorBefore($movies[5])
        ]);

        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[3]['name'], $documents[0]['name']);
        $this->assertEquals($movies[4]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorBefore($movies[4])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[2]['name'], $documents[0]['name']);
        $this->assertEquals($movies[3]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorBefore($movies[2])
        ]);
        $this->assertEquals(2, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);
        $this->assertEquals($movies[1]['name'], $documents[1]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorBefore($movies[1])
        ]);
        $this->assertEquals(1, count($documents));
        $this->assertEquals($movies[0]['name'], $documents[0]['name']);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::orderAsc('year'),
            Query::cursorBefore($movies[0])
        ]);
        $this->assertEmpty(count($documents));
    }

    public function testFindOrderByAndCursor(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY + CURSOR
         */
        $documentsTest = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('price'),
        ]);
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(1),
            Query::offset(0),
            Query::orderDesc('price'),
            Query::cursorAfter($documentsTest[0])
        ]);

        $this->assertEquals($documentsTest[1]['$id'], $documents[0]['$id']);
    }

    public function testFindOrderByIdAndCursor(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY ID + CURSOR
         */
        $documentsTest = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('$id'),
        ]);
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(1),
            Query::offset(0),
            Query::orderDesc('$id'),
            Query::cursorAfter($documentsTest[0])
        ]);

        $this->assertEquals($documentsTest[1]['$id'], $documents[0]['$id']);
    }

    public function testFindOrderByCreateDateAndCursor(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY CREATE DATE + CURSOR
         */
        $documentsTest = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('$createdAt'),
        ]);

        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(1),
            Query::offset(0),
            Query::orderDesc('$createdAt'),
            Query::cursorAfter($documentsTest[0])
        ]);

        $this->assertEquals($documentsTest[1]['$id'], $documents[0]['$id']);
    }

    public function testFindOrderByUpdateDateAndCursor(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * ORDER BY UPDATE DATE + CURSOR
         */
        $documentsTest = $database->find($this->getMoviesCollection(), [
            Query::limit(2),
            Query::offset(0),
            Query::orderDesc('$updatedAt'),
        ]);
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(1),
            Query::offset(0),
            Query::orderDesc('$updatedAt'),
            Query::cursorAfter($documentsTest[0])
        ]);

        $this->assertEquals($documentsTest[1]['$id'], $documents[0]['$id']);
    }

    public function testFindCreatedBefore(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test Query::createdBefore wrapper
         */
        $futureDate = '2050-01-01T00:00:00.000Z';
        $pastDate = '1900-01-01T00:00:00.000Z';

        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdBefore($futureDate),
            Query::limit(1)
        ]);

        $this->assertGreaterThan(0, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdBefore($pastDate),
            Query::limit(1)
        ]);

        $this->assertEquals(0, count($documents));
    }

    public function testFindCreatedAfter(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test Query::createdAfter wrapper
         */
        $futureDate = '2050-01-01T00:00:00.000Z';
        $pastDate = '1900-01-01T00:00:00.000Z';

        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdAfter($pastDate),
            Query::limit(1)
        ]);

        $this->assertGreaterThan(0, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdAfter($futureDate),
            Query::limit(1)
        ]);

        $this->assertEquals(0, count($documents));
    }

    public function testFindUpdatedBefore(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test Query::updatedBefore wrapper
         */
        $futureDate = '2050-01-01T00:00:00.000Z';
        $pastDate = '1900-01-01T00:00:00.000Z';

        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedBefore($futureDate),
            Query::limit(1)
        ]);

        $this->assertGreaterThan(0, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedBefore($pastDate),
            Query::limit(1)
        ]);

        $this->assertEquals(0, count($documents));
    }

    public function testFindUpdatedAfter(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test Query::updatedAfter wrapper
         */
        $futureDate = '2050-01-01T00:00:00.000Z';
        $pastDate = '1900-01-01T00:00:00.000Z';

        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedAfter($pastDate),
            Query::limit(1)
        ]);

        $this->assertGreaterThan(0, count($documents));

        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedAfter($futureDate),
            Query::limit(1)
        ]);

        $this->assertEquals(0, count($documents));
    }

    public function testFindCreatedBetween(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test Query::createdBetween wrapper
         */
        $pastDate = '1900-01-01T00:00:00.000Z';
        $futureDate = '2050-01-01T00:00:00.000Z';
        $recentPastDate = '2020-01-01T00:00:00.000Z';
        $nearFutureDate = '2025-01-01T00:00:00.000Z';

        // All documents should be between past and future
        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdBetween($pastDate, $futureDate),
            Query::limit(25)
        ]);

        $this->assertGreaterThan(0, count($documents));

        // No documents should exist in this range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdBetween($pastDate, $pastDate),
            Query::limit(25)
        ]);

        $this->assertEquals(0, count($documents));

        // Documents created between recent past and near future
        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdBetween($recentPastDate, $nearFutureDate),
            Query::limit(25)
        ]);

        $count = count($documents);

        // Same count should be returned with expanded range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::createdBetween($pastDate, $nearFutureDate),
            Query::limit(25)
        ]);

        $this->assertGreaterThanOrEqual($count, count($documents));
    }

    public function testFindUpdatedBetween(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test Query::updatedBetween wrapper
         */
        $pastDate = '1900-01-01T00:00:00.000Z';
        $futureDate = '2050-01-01T00:00:00.000Z';
        $recentPastDate = '2020-01-01T00:00:00.000Z';
        $nearFutureDate = '2025-01-01T00:00:00.000Z';

        // All documents should be between past and future
        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedBetween($pastDate, $futureDate),
            Query::limit(25)
        ]);

        $this->assertGreaterThan(0, count($documents));

        // No documents should exist in this range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedBetween($pastDate, $pastDate),
            Query::limit(25)
        ]);

        $this->assertEquals(0, count($documents));

        // Documents updated between recent past and near future
        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedBetween($recentPastDate, $nearFutureDate),
            Query::limit(25)
        ]);

        $count = count($documents);

        // Same count should be returned with expanded range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::updatedBetween($pastDate, $nearFutureDate),
            Query::limit(25)
        ]);

        $this->assertGreaterThanOrEqual($count, count($documents));
    }

    public function testFindLimit(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Limit
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(4),
            Query::offset(0),
            Query::orderAsc('name')
        ]);

        $this->assertEquals(4, count($documents));
        $this->assertEquals('Captain America: The First Avenger', $documents[0]['name']);
        $this->assertEquals('Captain Marvel', $documents[1]['name']);
        $this->assertEquals('Frozen', $documents[2]['name']);
        $this->assertEquals('Frozen II', $documents[3]['name']);
    }

    public function testFindLimitAndOffset(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Limit + Offset
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::limit(4),
            Query::offset(2),
            Query::orderAsc('name')
        ]);

        $this->assertEquals(4, count($documents));
        $this->assertEquals('Frozen', $documents[0]['name']);
        $this->assertEquals('Frozen II', $documents[1]['name']);
        $this->assertEquals('Work in Progress', $documents[2]['name']);
        $this->assertEquals('Work in Progress 2', $documents[3]['name']);
    }

    public function testFindOrQueries(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test that OR queries are handled correctly
         */
        $documents = $database->find($this->getMoviesCollection(), [
            Query::equal('director', ['TBD', 'Joe Johnston']),
            Query::equal('year', [2025]),
        ]);
        $this->assertEquals(1, count($documents));
    }
    public function testFindEdgeCases(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = 'edgeCases';

        $database->createCollection(Collection::create(id: $collection));

        $this->assertSame('value', $database->createAttribute($collection, Attribute::string(key: 'value', size: 256, required: true))->key);

        $values = [
            'NormalString',
            '{"type":"json","somekey":"someval"}',
            '{NormalStringInBraces}',
            '"NormalStringInDoubleQuotes"',
            '{"NormalStringInDoubleQuotesAndBraces"}',
            "'NormalStringInSingleQuotes'",
            "{'NormalStringInSingleQuotesAndBraces'}",
            "SingleQuote'InMiddle",
            'DoubleQuote"InMiddle',
            'Slash/InMiddle',
            'Backslash\InMiddle',
            'Colon:InMiddle',
            '"quoted":"colon"'
        ];

        foreach ($values as $value) {
            $database->createDocument($collection, new Document([
                '$id' => Id::unique(),
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any())
                ],
                'value' => $value
            ]));
        }

        /**
         * Check Basic
         */
        $documents = $database->find($collection);

        $this->assertEquals(count($values), count($documents));
        $this->assertNotEmpty($documents[0]->getId());
        $this->assertEquals($collection, $documents[0]->getCollection());
        $this->assertEquals(['any'], $documents[0]->getPermissionsByType(PermissionType::Read));
        $this->assertEquals(['any'], $documents[0]->getPermissionsByType(PermissionType::Update));
        $this->assertEquals(['any'], $documents[0]->getPermissionsByType(PermissionType::Delete));
        $this->assertEquals($values[0], $documents[0]->getAttribute('value'));

        /**
         * Check `equals` query
         */
        foreach ($values as $value) {
            $documents = $database->find($collection, [
                Query::limit(25),
                Query::equal('value', [$value])
            ]);

            $this->assertEquals(1, count($documents));
            $this->assertEquals($value, $documents[0]->getAttribute('value'));
        }
    }

    public function testNestedIDQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $database->createCollection(Collection::create(id: 'movies_nested_id', permissions: [
            Permission::create(Role::any()),
            Permission::update(Role::users())
        ]));

        $this->assertSame('name', $database->createAttribute('movies_nested_id', Attribute::string(key: 'name', size: 128, required: true))->key);

        $database->createDocument('movies_nested_id', new Document([
            '$id' => Id::custom('1'),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => '1',
        ]));

        $database->createDocument('movies_nested_id', new Document([
            '$id' => Id::custom('2'),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => '2',
        ]));

        $database->createDocument('movies_nested_id', new Document([
            '$id' => Id::custom('3'),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => '3',
        ]));

        $queries = [
            Query::or([
                Query::equal('$id', ["1"]),
                Query::equal('$id', ["2"])
            ])
        ];

        $documents = $database->find('movies_nested_id', $queries);
        $this->assertCount(2, $documents);

        // Make sure the query was not modified by reference
        $nested = $queries[0]->getValues()[0];
        $this->assertInstanceOf(Query::class, $nested);
        $this->assertEquals($nested->getAttribute(), '$id');

        $count = $database->count('movies_nested_id', $queries);
        $this->assertEquals(2, $count);
    }

    public function testFindNotBetween(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        // Test notBetween with price range - should return documents outside the range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('price', 25.94, 25.99),
        ]);
        $this->assertEquals(4, count($documents)); // All movies except the 2 in the price range

        // Test notBetween with range that includes no documents - should return all documents
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('price', 30, 35),
        ]);
        $this->assertEquals(6, count($documents));

        // Test notBetween with date range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('$createdAt', '1975-12-06', '2050-12-06'),
        ]);
        $this->assertEquals(0, count($documents)); // No movies outside this wide date range

        // Test notBetween with narrower date range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('$createdAt', '2000-01-01', '2001-01-01'),
        ]);
        $this->assertEquals(6, count($documents)); // All movies should be outside this narrow range

        // Test notBetween with updated date range
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('$updatedAt', '2000-01-01T00:00:00.000+00:00', '2001-01-01T00:00:00.000+00:00'),
        ]);
        $this->assertEquals(6, count($documents)); // All movies should be outside this narrow range

        // Test notBetween with year range (integer values)
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('year', 2005, 2007),
        ]);
        $this->assertLessThanOrEqual(6, count($documents)); // Movies outside 2005-2007 range

        // Test notBetween with reversed range (start > end) - should still work
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('price', 25.99, 25.94), // Note: reversed order
        ]);
        $this->assertGreaterThanOrEqual(4, count($documents)); // Should handle reversed range gracefully

        // Test notBetween with same start and end values
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('year', 2006, 2006),
        ]);
        $this->assertGreaterThanOrEqual(5, count($documents)); // All movies except those from exactly 2006

        // Test notBetween combined with other filters
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('price', 25.94, 25.99),
            Query::orderDesc('year'),
            Query::limit(2)
        ]);
        $this->assertEquals(2, count($documents)); // Limited results, ordered, excluding price range

        // Test notBetween with extreme ranges
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('year', -1000, 1000), // Very wide range
        ]);
        $this->assertLessThanOrEqual(6, count($documents)); // Movies outside this range

        // Test notBetween with float precision
        $documents = $database->find($this->getMoviesCollection(), [
            Query::notBetween('price', 25.945, 25.955), // Very narrow range
        ]);
        $this->assertGreaterThanOrEqual(4, count($documents)); // Most movies should be outside this narrow range
    }

    public function testFindSelect(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year', '$id'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year', '$sequence'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year', '$collection'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year', '$createdAt'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year', '$updatedAt'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }

        $documents = $database->find($this->getMoviesCollection(), [
            Query::select(['name', 'year', '$permissions'])
        ]);

        foreach ($documents as $document) {
            $this->assertArrayHasKey('name', $document);
            $this->assertArrayHasKey('year', $document);
            $this->assertArrayNotHasKey('director', $document);
            $this->assertArrayNotHasKey('price', $document);
            $this->assertArrayNotHasKey('active', $document);
            $this->assertArrayHasKey('$id', $document);
            $this->assertArrayHasKey('$sequence', $document);
            $this->assertArrayHasKey('$collection', $document);
            $this->assertArrayHasKey('$createdAt', $document);
            $this->assertArrayHasKey('$updatedAt', $document);
            $this->assertArrayHasKey('$permissions', $document);
        }
    }

    public function testForeach(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        /**
         * Test, foreach generator on empty collection
         */
        $database->createCollection(Collection::create(id: 'moviesEmpty'));
        $documents = [];
        foreach ($database->cursor('moviesEmpty', batchSize: 2) as $document) {
            $documents[] = $document;
        }
        $this->assertEquals(0, \count($documents));
        $database->deleteCollection('moviesEmpty');
        $this->assertNull($database->findCollection('moviesEmpty'));

        /**
         * Test, foreach generator
         */
        $documents = [];
        foreach ($database->cursor($this->getMoviesCollection(), batchSize: 2) as $document) {
            $documents[] = $document;
        }
        $this->assertEquals(6, count($documents));

        /**
         * Test, foreach goes through all the documents
         */
        $documents = [];
        foreach ($database->cursor($this->getMoviesCollection(), batchSize: 2) as $document) {
            $documents[] = $document;
        }
        $this->assertEquals(6, count($documents));

        /**
         * Test, foreach with initial cursor
         */

        $first = $documents[0];
        $documents = [];
        foreach ($database->cursor($this->getMoviesCollection(), [Query::cursorAfter($first)], batchSize: 2) as $document) {
            $documents[] = $document;
        }
        $this->assertEquals(5, count($documents));

        /**
         * Test, foreach with initial offset
         */

        $documents = [];
        foreach ($database->cursor($this->getMoviesCollection(), [Query::offset(2)], batchSize: 2) as $document) {
            $documents[] = $document;
        }
        $this->assertEquals(4, count($documents));

        /**
         * Test, cursor before throws error
         */
        try {
            $database->cursor($this->getMoviesCollection(), [Query::cursorBefore($documents[0]), Query::offset(2)]);
            $this->fail('A cursor before was accepted');

        } catch (Throwable $e) {
            $this->assertInstanceOf(DatabaseException::class, $e);
            $this->assertEquals('Cursor ' . CursorDirection::Before->value . ' not supported in this method.', $e->getMessage());
        }

    }
    public function testCount(): void
    {
        $this->initMoviesFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $count = $database->count($this->getMoviesCollection());
        $this->assertEquals(6, $count);
        $count = $database->count($this->getMoviesCollection(), [Query::equal('year', [2019])]);

        $this->assertEquals(2, $count);
        $count = $database->count($this->getMoviesCollection(), [Query::equal('with-dash', ['Works'])]);
        $this->assertEquals(2, $count);
        $count = $database->count($this->getMoviesCollection(), [Query::equal('with-dash', ['Works2', 'Works3'])]);
        $this->assertEquals(4, $count);

        $this->getDatabase()->getAuthorization()->removeRole('user:x');
        $count = $database->count($this->getMoviesCollection());
        $this->assertEquals(5, $count);
        $this->getDatabase()->getAuthorization()->addRole('user:x');

        $this->getDatabase()->getAuthorization()->disable();
        $count = $database->count($this->getMoviesCollection());
        $this->assertEquals(6, $count);
        $this->getDatabase()->getAuthorization()->reset();

        $this->getDatabase()->getAuthorization()->disable();
        $count = $database->count($this->getMoviesCollection(), [], 3);
        $this->assertEquals(3, $count);
        $this->getDatabase()->getAuthorization()->reset();

        /**
         * Test that OR queries are handled correctly
         */
        $this->getDatabase()->getAuthorization()->disable();
        $count = $database->count($this->getMoviesCollection(), [
            Query::equal('director', ['TBD', 'Joe Johnston']),
            Query::equal('year', [2025]),
        ]);
        $this->assertEquals(1, $count);
        $this->getDatabase()->getAuthorization()->reset();
    }

    public function testEncodeDecode(): void
    {
        $collection = new Document([
            '$collection' => Id::custom(Database::METADATA),
            '$id' => Id::custom('users'),
            'name' => 'Users',
            'attributes' => [
                [
                    '$id' => Id::custom('name'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 256,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('email'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 1024,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('status'),
                    'type' => ColumnType::Integer,
                    'format' => '',
                    'size' => 0,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('password'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 16384,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('passwordUpdate'),
                    'type' => ColumnType::Datetime,
                    'format' => '',
                    'size' => 0,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => ['datetime'],
                ],
                [
                    '$id' => Id::custom('registration'),
                    'type' => ColumnType::Datetime,
                    'format' => '',
                    'size' => 0,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => ['datetime'],
                ],
                [
                    '$id' => Id::custom('emailVerification'),
                    'type' => ColumnType::Boolean,
                    'format' => '',
                    'size' => 0,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('reset'),
                    'type' => ColumnType::Boolean,
                    'format' => '',
                    'size' => 0,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('prefs'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 16384,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => ['json']
                ],
                [
                    '$id' => Id::custom('sessions'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 16384,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => ['json'],
                ],
                [
                    '$id' => Id::custom('tokens'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 16384,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => ['json'],
                ],
                [
                    '$id' => Id::custom('memberships'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 16384,
                    'signed' => true,
                    'required' => false,
                    'array' => false,
                    'filters' => ['json'],
                ],
                [
                    '$id' => Id::custom('roles'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 128,
                    'signed' => true,
                    'required' => false,
                    'array' => true,
                    'filters' => [],
                ],
                [
                    '$id' => Id::custom('tags'),
                    'type' => ColumnType::String,
                    'format' => '',
                    'size' => 128,
                    'signed' => true,
                    'required' => false,
                    'array' => true,
                    'filters' => ['json'],
                ],
            ],
            'indexes' => [
                [
                    '$id' => Id::custom('_key_email'),
                    'type' => IndexType::Unique,
                    'attributes' => ['email'],
                    'lengths' => [1024],
                    'orders' => [OrderDirection::Asc->value],
                ]
            ],
        ]);

        $document = new Document([
            '$id' => Id::custom('608fdbe51361a'),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::user('608fdbe51361a')),
                Permission::update(Role::user('608fdbe51361a')),
                Permission::delete(Role::user('608fdbe51361a')),
            ],
            'email' => 'test@example.com',
            'emailVerification' => false,
            'status' => 1,
            'password' => 'randomhash',
            'passwordUpdate' => '2000-06-12 14:12:55',
            'registration' => '1975-06-12 14:12:55+01:00',
            'reset' => false,
            'name' => 'My Name',
            'prefs' => new \stdClass(),
            'sessions' => [],
            'tokens' => [],
            'memberships' => [],
            'roles' => [
                'admin',
                'developer',
                'tester',
            ],
            'tags' => [
                ['$id' => '1', 'label' => 'x'],
                ['$id' => '2', 'label' => 'y'],
                ['$id' => '3', 'label' => 'z'],
            ],
        ]);

        /** @var Database $database */
        $database = $this->getDatabase();

        $result = $database->encode($collection, $document);

        $this->assertEquals('608fdbe51361a', $result->getAttribute('$id'));
        $this->assertContains('read("any")', $result->getPermissions());
        $this->assertContains('read("any")', $result->getPermissions());
        $this->assertContains('any', $result->getPermissionsByType(PermissionType::Read));
        $this->assertContains(Permission::create(Role::user(Id::custom('608fdbe51361a'))), $result->getPermissions());
        $this->assertContains('user:608fdbe51361a', $result->getPermissionsByType(PermissionType::Create));
        $this->assertContains('user:608fdbe51361a', $this->writeRoles($result));
        $this->assertEquals('test@example.com', $result->getAttribute('email'));
        $this->assertEquals(false, $result->getAttribute('emailVerification'));
        $this->assertEquals(1, $result->getAttribute('status'));
        $this->assertEquals('randomhash', $result->getAttribute('password'));
        $this->assertEquals('2000-06-12 14:12:55.000', $result->getAttribute('passwordUpdate'));
        $this->assertEquals('1975-06-12 13:12:55.000', $result->getAttribute('registration'));
        $this->assertEquals(false, $result->getAttribute('reset'));
        $this->assertEquals('My Name', $result->getAttribute('name'));
        $this->assertEquals('{}', $result->getAttribute('prefs'));
        $this->assertEquals('[]', $result->getAttribute('sessions'));
        $this->assertEquals('[]', $result->getAttribute('tokens'));
        $this->assertEquals('[]', $result->getAttribute('memberships'));
        $this->assertEquals(['admin', 'developer', 'tester',], $result->getAttribute('roles'));
        $this->assertEquals(['{"$id":"1","label":"x"}', '{"$id":"2","label":"y"}', '{"$id":"3","label":"z"}',], $result->getAttribute('tags'));

        $result = $database->decode($collection, $document);

        $this->assertEquals('608fdbe51361a', $result->getAttribute('$id'));
        $this->assertContains('read("any")', $result->getPermissions());
        $this->assertContains('read("any")', $result->getPermissions());
        $this->assertContains('any', $result->getPermissionsByType(PermissionType::Read));
        $this->assertContains(Permission::create(Role::user('608fdbe51361a')), $result->getPermissions());
        $this->assertContains('user:608fdbe51361a', $result->getPermissionsByType(PermissionType::Create));
        $this->assertContains('user:608fdbe51361a', $this->writeRoles($result));
        $this->assertEquals('test@example.com', $result->getAttribute('email'));
        $this->assertEquals(false, $result->getAttribute('emailVerification'));
        $this->assertEquals(1, $result->getAttribute('status'));
        $this->assertEquals('randomhash', $result->getAttribute('password'));
        $this->assertEquals('2000-06-12T14:12:55.000+00:00', $result->getAttribute('passwordUpdate'));
        $this->assertEquals('1975-06-12T13:12:55.000+00:00', $result->getAttribute('registration'));
        $this->assertEquals(false, $result->getAttribute('reset'));
        $this->assertEquals('My Name', $result->getAttribute('name'));
        $this->assertEquals([], $result->getAttribute('prefs'));
        $this->assertEquals([], $result->getAttribute('sessions'));
        $this->assertEquals([], $result->getAttribute('tokens'));
        $this->assertEquals([], $result->getAttribute('memberships'));
        $this->assertEquals(['admin', 'developer', 'tester',], $result->getAttribute('roles'));
        $this->assertEquals([
            new Document(['$id' => '1', 'label' => 'x']),
            new Document(['$id' => '2', 'label' => 'y']),
            new Document(['$id' => '3', 'label' => 'z']),
        ], $result->getAttribute('tags'));
    }
    public function testUpdateDocumentConflict(): void
    {
        $document = $this->initDocumentsFixture(__FUNCTION__);

        $document->setAttribute('integer_signed', 7);
        $result = $this->getDatabase()->withRequestTimestamp(new \DateTime(), function () use ($document) {
            return $this->getDatabase()->updateDocument($document->getCollection(), $document->getId(), $document);
        });
        $this->assertEquals(7, $result->getAttribute('integer_signed'));

        $oneHourAgo = (new \DateTime())->sub(new \DateInterval('PT1H'));
        $document->setAttribute('integer_signed', 8);
        try {
            $this->getDatabase()->withRequestTimestamp($oneHourAgo, function () use ($document) {
                return $this->getDatabase()->updateDocument($document->getCollection(), $document->getId(), $document);
            });
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertTrue($e instanceof ConflictException);
            $this->assertEquals('Document was updated after the request timestamp', $e->getMessage());
        }
    }
    public function testDeleteDocumentConflict(): void
    {
        $document = $this->initDocumentsFixture(__FUNCTION__);

        $oneHourAgo = (new \DateTime())->sub(new \DateInterval('PT1H'));
        $this->expectException(ConflictException::class);
        $this->getDatabase()->withRequestTimestamp($oneHourAgo, function () use ($document) {
            return $this->getDatabase()->deleteDocument($document->getCollection(), $document->getId());
        });
    }
    public function testUpdateDocumentDuplicatePermissions(): void
    {
        $document = $this->initDocumentsFixture(__FUNCTION__);

        $new = $this->getDatabase()->updateDocument($document->getCollection(), $document->getId(), $document);

        $new
            ->setAttribute('$permissions', Permission::read(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::read(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::create(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::create(Role::guests()), SetType::Append);

        $this->getDatabase()->updateDocument($new->getCollection(), $new->getId(), $new);

        $new = $this->getDatabase()->getDocument($new->getCollection(), $new->getId());

        $this->assertContains('guests', $new->getPermissionsByType(PermissionType::Read));
        $this->assertContains('guests', $new->getPermissionsByType(PermissionType::Create));

        $database = $this->getDatabase();
        $collection = 'dupCase';
        $database->createCollection(Collection::create(id: $collection));

        $stored = $database->createDocument($collection, new Document([
            '$id' => 'caseSensitive',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]));

        $stored->setAttribute('$id', 'CaseSensitive');
        $stored
            ->setAttribute('$permissions', Permission::read(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::read(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::create(Role::guests()), SetType::Append)
            ->setAttribute('$permissions', Permission::create(Role::guests()), SetType::Append);

        $renamed = $database->updateDocument($collection, 'caseSensitive', $stored);
        $this->assertSame('CaseSensitive', $renamed->getId());

        $updated = $database->getDocument($collection, 'CaseSensitive');
        $this->assertSame('CaseSensitive', $updated->getId());
        $this->assertContains('guests', $updated->getPermissionsByType(PermissionType::Read));
        $this->assertContains('guests', $updated->getPermissionsByType(PermissionType::Create));
        $this->assertContains('any', $updated->getPermissionsByType(PermissionType::Create));
    }

    /**
     * Test that DuplicateException messages differentiate between
     * document ID duplicates and unique index violations.
     */
    public function testDuplicateExceptionMessages(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::IndexUnique)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: 'duplicateMessages'));
        $database->createAttribute('duplicateMessages', Attribute::string(key: 'email', size: 128, required: true));
        $database->createIndex('duplicateMessages', Index::unique(key: 'emailUnique', attributes: ['email'], lengths: [128]));

        $database->createDocument('duplicateMessages', new Document([
            '$id' => 'dup_msg_1',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'email' => 'test@example.com',
        ]));

        try {
            $database->createDocument('duplicateMessages', new Document([
                '$id' => 'dup_msg_1',
                '$permissions' => [
                    Permission::read(Role::any()),
                ],
                'email' => 'different@example.com',
            ]));
            $this->fail('Expected DuplicateException for duplicate document ID');
        } catch (DuplicateException $e) {
            $this->assertNotInstanceOf(UniqueException::class, $e);
            $this->assertStringContainsString('Document already exists', $e->getMessage());
        }

        try {
            $database->createDocument('duplicateMessages', new Document([
                '$id' => 'dup_msg_2',
                '$permissions' => [
                    Permission::read(Role::any()),
                ],
                'email' => 'test@example.com',
            ]));
            $this->fail('Expected UniqueException for unique index violation');
        } catch (DuplicateException $e) {
            $this->assertInstanceOf(UniqueException::class, $e);
            $this->assertSame('Unique index violation', $e->getMessage());
        }

        // '_uid' is the document ID column, so a conflicting value containing it must not be read as an ID conflict.
        $database->createDocument('duplicateMessages', new Document([
            '$id' => 'dup_msg_3',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'email' => 'prefix_uid_suffix@example.com',
        ]));

        try {
            $database->createDocument('duplicateMessages', new Document([
                '$id' => 'dup_msg_4',
                '$permissions' => [
                    Permission::read(Role::any()),
                ],
                'email' => 'prefix_uid_suffix@example.com',
            ]));
            $this->fail('Expected UniqueException for unique index violation on a value containing _uid');
        } catch (DuplicateException $e) {
            $this->assertInstanceOf(UniqueException::class, $e);
            $this->assertSame('Unique index violation', $e->getMessage());
        }

        $database->deleteCollection('duplicateMessages');
    }

    public function testDeleteBulkDocuments(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: 'bulk_delete', attributes: [
            Attribute::string(key: 'text', size: 100, required: true),
            Attribute::integer(key: 'integer', width: IntegerWidth::Bits64, required: true)
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any())
        ], documentSecurity: false));

        $this->propagateBulkDocuments('bulk_delete');

        $docs = $database->find('bulk_delete');
        $this->assertCount(10, $docs);

        /**
         * Test Short select query, test pagination as well, Add order to select
         */
        $selects = ['$sequence', '$id', '$collection', '$permissions', '$updatedAt'];

        $count = $database->deleteDocuments(
            collection: 'bulk_delete',
            queries: [
                Query::select([...$selects, '$createdAt']),
                Query::cursorAfter($docs[6]),
                Query::greaterThan('$createdAt', '2000-01-01'),
                Query::orderAsc('$createdAt'),
                Query::orderAsc(),
                Query::limit(2),
            ],
            batchSize: 1
        );

        $this->assertEquals(2, $count);

        // TEST: Bulk Delete All Documents
        $this->assertEquals(8, $database->deleteDocuments('bulk_delete'));

        $docs = $database->find('bulk_delete');
        $this->assertCount(0, $docs);

        // TEST: Bulk delete documents with queries.
        $this->propagateBulkDocuments('bulk_delete');

        $results = [];
        $count = $database->deleteDocuments('bulk_delete', [
            Query::greaterThanEqual('integer', 5)
        ], onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(5, $count);

        foreach ($results as $document) {
            $this->assertGreaterThanOrEqual(5, $document->getAttribute('integer'));
        }

        $docs = $database->find('bulk_delete');
        $this->assertEquals(5, \count($docs));

        // TEST (FAIL): Can't delete documents in the past
        $oneHourAgo = (new \DateTime())->sub(new \DateInterval('PT1H'));

        try {
            $this->getDatabase()->withRequestTimestamp($oneHourAgo, function () {
                return $this->getDatabase()->deleteDocuments('bulk_delete');
            });
            $this->fail('Failed to throw exception');
        } catch (ConflictException $e) {
            $this->assertEquals('Document was updated after the request timestamp', $e->getMessage());
        }

        // TEST (FAIL): Bulk delete all documents with invalid collection permission
        $database->updateCollection('bulk_delete', new CollectionUpdate(permissions: [], documentSecurity: false));
        try {
            $database->deleteDocuments('bulk_delete');
            $this->fail('Bulk deleted documents with invalid collection permission');
        } catch (\Utopia\Database\Exception\Authorization) {
        }

        $database->updateCollection('bulk_delete', new CollectionUpdate(permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any())
        ], documentSecurity: false));

        $this->assertEquals(5, $database->deleteDocuments('bulk_delete'));
        $this->assertEquals(0, \count($this->getDatabase()->find('bulk_delete')));

        // TEST: Make sure we can't delete documents we don't have permissions for
        $database->updateCollection('bulk_delete', new CollectionUpdate(permissions: [
            Permission::create(Role::any()),
        ], documentSecurity: true));
        $this->propagateBulkDocuments('bulk_delete', documentSecurity: true);

        $this->assertEquals(0, $database->deleteDocuments('bulk_delete'));

        $documents = $this->getDatabase()->getAuthorization()->skip(function () use ($database) {
            return $database->find('bulk_delete');
        });

        $this->assertEquals(10, \count($documents));

        $database->updateCollection('bulk_delete', new CollectionUpdate(permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any())
        ], documentSecurity: false));

        $database->deleteDocuments('bulk_delete');

        $this->assertEquals(0, \count($this->getDatabase()->find('bulk_delete')));

        // Teardown
        $database->deleteCollection('bulk_delete');
    }

    public function testDeleteBulkDocumentsQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: 'bulk_delete_queries', attributes: [
            Attribute::string(key: 'text', size: 100, required: true),
            Attribute::integer(key: 'integer', width: IntegerWidth::Bits64, required: true)
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any())
        ], documentSecurity: false));

        // Test limit
        $this->propagateBulkDocuments('bulk_delete_queries');

        $this->assertEquals(5, $database->deleteDocuments('bulk_delete_queries', [Query::limit(5)]));
        $this->assertEquals(5, \count($database->find('bulk_delete_queries')));

        $this->assertEquals(5, $database->deleteDocuments('bulk_delete_queries', [Query::limit(5)]));
        $this->assertEquals(0, \count($database->find('bulk_delete_queries')));

        // Test Limit more than batchSize
        $this->propagateBulkDocuments('bulk_delete_queries', Database::BATCH_SIZE * 2);
        $this->assertEquals(Database::BATCH_SIZE * 2, \count($database->find('bulk_delete_queries', [Query::limit(Database::BATCH_SIZE * 2)])));
        $this->assertEquals(Database::BATCH_SIZE + 2, $database->deleteDocuments('bulk_delete_queries', [Query::limit(Database::BATCH_SIZE + 2)]));
        $this->assertEquals(Database::BATCH_SIZE - 2, \count($database->find('bulk_delete_queries', [Query::limit(Database::BATCH_SIZE * 2)])));
        $this->assertEquals(Database::BATCH_SIZE - 2, $this->getDatabase()->deleteDocuments('bulk_delete_queries'));

        // Test Offset
        $this->propagateBulkDocuments('bulk_delete_queries', 100);
        $this->assertEquals(50, $database->deleteDocuments('bulk_delete_queries', [Query::offset(50)]));

        $docs = $database->find('bulk_delete_queries', [Query::limit(100)]);
        $this->assertEquals(50, \count($docs));

        $lastDoc = \end($docs);
        $this->assertNotEmpty($lastDoc);
        $this->assertEquals('doc49', $lastDoc->getId());
        $this->assertEquals(50, $database->deleteDocuments('bulk_delete_queries'));

        $database->deleteCollection('bulk_delete_queries');
    }

    public function testDeleteBulkDocumentsKeepsDocumentsThatStoppedMatching(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collectionId = 'bulk_delete_stopped_matching';
        $expired = '2000-01-01T00:00:00.000+00:00';
        $refreshed = '2100-01-01T00:00:00.000+00:00';
        $filter = Query::lessThan('expiresAt', '2050-01-01T00:00:00.000+00:00');

        $database->createCollection(Collection::create(id: $collectionId, attributes: [
            Attribute::datetime(key: 'expiresAt', required: true),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));

        foreach (['first' => $expired, 'second' => $expired, 'third' => $expired, 'fourth' => $refreshed] as $id => $expiresAt) {
            $database->createDocument($collectionId, new Document([
                '$id' => $id,
                '$permissions' => [Permission::read(Role::any())],
                'expiresAt' => $expiresAt,
            ]));
        }

        $found = $database->find($collectionId, [$filter]);
        $this->assertCount(3, $found);
        $database->updateDocument($collectionId, 'second', new Document(['expiresAt' => $refreshed]));

        $collection = $database->getCollection($collectionId);
        $sequences = [];
        $ids = [];
        foreach ($found as $document) {
            $sequence = $document->getSequence();
            $this->assertNotNull($sequence);
            $sequences[] = $sequence;
            $ids[] = $document->getId();
        }

        $deleted = $database->getAdapter()->deleteDocumentsMatching($collection, $sequences, $ids, $database->convertQueries($collection, [$filter]));

        $this->assertSame(2, $deleted);
        $remaining = \array_map(static fn (Document $document): string => $document->getId(), $database->find($collectionId, [Query::orderAsc('$id')]));
        $this->assertSame(['fourth', 'second'], $remaining);
        $this->assertSame($refreshed, $database->getDocument($collectionId, 'second')->getAttribute('expiresAt'));

        $database->deleteCollection($collectionId);
    }

    public function testDeleteBulkDocumentsWithAFloatFilterDeletesWhatTheFindMatched(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collectionId = 'bulk_delete_float_filter';
        $filter = Query::greaterThan('score', 1.0E-20);

        $database->createCollection(Collection::create(id: $collectionId, attributes: [
            Attribute::float(key: 'score', required: true),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));

        foreach (['tiny' => 1.0E-21, 'large' => 1.5, 'negative' => -1.0] as $id => $score) {
            $database->createDocument($collectionId, new Document([
                '$id' => $id,
                '$permissions' => [Permission::read(Role::any())],
                'score' => $score,
            ]));
        }

        $found = \array_map(static fn (Document $document): string => $document->getId(), $database->find($collectionId, [$filter]));
        $deleted = [];
        $count = $database->deleteDocuments($collectionId, [$filter], onNext: function (Document $document) use (&$deleted): void {
            $deleted[] = $document->getId();
        });

        \sort($found);
        \sort($deleted);
        $this->assertContains('large', $found);
        $this->assertSame(\count($found), $count);
        $this->assertSame($found, $deleted);
        $remaining = \array_map(static fn (Document $document): string => $document->getId(), $database->find($collectionId));
        $this->assertSame([], \array_values(\array_intersect($found, $remaining)));
        $this->assertContains('negative', $remaining);

        $database->deleteCollection($collectionId);
    }

    public function testDeleteBulkDocumentsWithCallbackSupport(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $database->createCollection(Collection::create(id: 'bulk_delete_with_callback', attributes: [
            Attribute::string(key: 'text', size: 100, required: true),
            Attribute::integer(key: 'integer', width: IntegerWidth::Bits64, required: true)
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::delete(Role::any())
        ], documentSecurity: false));

        $this->propagateBulkDocuments('bulk_delete_with_callback');

        $docs = $database->find('bulk_delete_with_callback');
        $this->assertCount(10, $docs);

        /**
         * Test Short select query, test pagination as well, Add order to select
         */
        $selects = ['$sequence', '$id', '$collection', '$permissions', '$updatedAt'];

        try {
            // a non existent document to test the error thrown
            $database->deleteDocuments(
                collection: 'bulk_delete_with_callback',
                queries: [
                    Query::select([...$selects, '$createdAt']),
                    Query::lessThan('$createdAt', '1800-01-01'),
                    Query::orderAsc('$createdAt'),
                    Query::orderAsc(),
                    Query::limit(1),
                ],
                batchSize: 1,
                onNext: function () {
                    throw new Exception("Error thrown to test that deletion doesn't stop and error is caught");
                }
            );
        } catch (Exception $e) {
            $this->assertEquals("Error thrown to test that deletion doesn't stop and error is caught", $e->getMessage());
        }

        $docs = $database->find('bulk_delete_with_callback');
        $this->assertCount(10, $docs);

        $deleted = 0;
        $count = $database->deleteDocuments(
            collection: 'bulk_delete_with_callback',
            queries: [
                Query::select([...$selects, '$createdAt']),
                Query::cursorAfter($docs[6]),
                Query::greaterThan('$createdAt', '2000-01-01'),
                Query::orderAsc('$createdAt'),
                Query::orderAsc(),
                Query::limit(2),
            ],
            batchSize: 1,
            onNext: function () use (&$deleted) {
                $deleted++;
            }
        );

        $this->assertEquals(2, $count);
        $this->assertEquals(2, $deleted);

        // TEST: Bulk Delete All Documents without passing callbacks
        $this->assertEquals(8, $database->deleteDocuments('bulk_delete_with_callback'));

        $docs = $database->find('bulk_delete_with_callback');
        $this->assertCount(0, $docs);

        // TEST: Bulk delete documents with queries with callbacks
        $this->propagateBulkDocuments('bulk_delete_with_callback');

        $results = [];
        $count = $database->deleteDocuments('bulk_delete_with_callback', [
            Query::greaterThanEqual('integer', 5)
        ], onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(5, $count);

        foreach ($results as $document) {
            $this->assertGreaterThanOrEqual(5, $document->getAttribute('integer'));
        }

        $docs = $database->find('bulk_delete_with_callback');
        $this->assertEquals(5, \count($docs));

        // Teardown
        $database->deleteCollection('bulk_delete_with_callback');
    }

    public function testUpdateDocumentsQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'testUpdateDocumentsQueries';

        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'text', size: 64, required: true),
            Attribute::integer(key: 'integer', width: IntegerWidth::Bits64, required: true),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any())
        ]));

        // Test limit
        $this->propagateBulkDocuments($collection, 100);

        $this->assertEquals(10, $database->updateDocuments($collection, new Document([
            'text' => 'text📝 updated',
        ]), [Query::limit(10)]));

        $this->assertEquals(10, \count($database->find($collection, [Query::equal('text', ['text📝 updated'])])));
        $this->assertEquals(100, $database->deleteDocuments($collection));
        $this->assertEquals(0, \count($database->find($collection)));

        // Test Offset
        $this->propagateBulkDocuments($collection, 100);
        $this->assertEquals(50, $database->updateDocuments($collection, new Document([
            'text' => 'text📝 updated',
        ]), [
            Query::offset(50),
        ]));

        $docs = $database->find($collection, [Query::equal('text', ['text📝 updated']), Query::limit(100)]);
        $this->assertCount(50, $docs);

        $lastDoc = end($docs);
        $this->assertNotEmpty($lastDoc);
        $this->assertEquals('doc99', $lastDoc->getId());

        $this->assertEquals(100, $database->deleteDocuments($collection));
    }

    public function testEmptyOperatorValues(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $this->initDocumentsFixture();

        try {
            $database->findOne($this->getDocumentsCollection(), [
                Query::equal('string', []),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertEquals('Invalid query: Equal queries require at least one value.', $e->getMessage());
        }

        try {
            $database->findOne($this->getDocumentsCollection(), [
                Query::containsString('string', []),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertEquals('Invalid query: Contains queries require at least one value.', $e->getMessage());
        }
    }

    public function testSingleDocumentDateOperations(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'normal_date_operations';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128))->key);

        $database->setPreserveDates(true);

        $createDate = '2000-01-01T10:00:00.000+00:00';
        $updateDate = '2000-02-01T15:30:00.000+00:00';
        $date1 = '2000-01-01T10:00:00.000+00:00';
        $date2 = '2000-02-01T15:30:00.000+00:00';
        $date3 = '2000-03-01T20:45:00.000+00:00';
        // Test 1: Create with custom createdAt, then update with custom updatedAt
        $doc = $database->createDocument($collection, new Document([
            '$id' => 'doc1',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'initial',
            '$createdAt' => $createDate
        ]));

        $this->assertEquals($createDate, $doc->getAttribute('$createdAt'));
        $this->assertNotEquals($createDate, $doc->getAttribute('$updatedAt'));

        // Update with custom updatedAt
        $doc->setAttribute('string', 'updated');
        $doc->setAttribute('$updatedAt', $updateDate);
        $updatedDoc = $database->updateDocument($collection, 'doc1', $doc);

        $this->assertEquals($createDate, $updatedDoc->getAttribute('$createdAt'));
        $this->assertEquals($updateDate, $updatedDoc->getAttribute('$updatedAt'));

        // Test 2: Create with both custom dates
        $doc2 = $database->createDocument($collection, new Document([
            '$id' => 'doc2',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'both_dates',
            '$createdAt' => $createDate,
            '$updatedAt' => $updateDate
        ]));

        $this->assertEquals($createDate, $doc2->getAttribute('$createdAt'));
        $this->assertEquals($updateDate, $doc2->getAttribute('$updatedAt'));

        // Test 3: Create without dates, then update with custom dates
        $doc3 = $database->createDocument($collection, new Document([
            '$id' => 'doc3',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'no_dates'
        ]));

        $doc3->setAttribute('string', 'updated_no_dates');
        $doc3->setAttribute('$createdAt', $createDate);
        $doc3->setAttribute('$updatedAt', $updateDate);
        $updatedDoc3 = $database->updateDocument($collection, 'doc3', $doc3);

        $this->assertEquals($createDate, $updatedDoc3->getAttribute('$createdAt'));
        $this->assertEquals($updateDate, $updatedDoc3->getAttribute('$updatedAt'));

        // Test 4: Update only createdAt
        $doc4 = $database->createDocument($collection, new Document([
            '$id' => 'doc4',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'initial'
        ]));

        $originalCreatedAt4 = $doc4->getAttribute('$createdAt');
        $originalUpdatedAt4 = $doc4->getAttribute('$updatedAt');

        sleep(1); // Ensure $updatedAt differs when adapter timestamp precision is seconds

        $doc4->setAttribute('$updatedAt', null);
        $doc4->setAttribute('$createdAt', null);
        $updatedDoc4 = $database->updateDocument($collection, 'doc4', document: $doc4);

        $this->assertEquals($originalCreatedAt4, $updatedDoc4->getAttribute('$createdAt'));
        $this->assertNotEquals($originalUpdatedAt4, $updatedDoc4->getAttribute('$updatedAt'));

        // Test 5: Update only updatedAt
        $updatedDoc4->setAttribute('$updatedAt', $updateDate);
        $updatedDoc4->setAttribute('$createdAt', $createDate);
        $finalDoc4 = $database->updateDocument($collection, 'doc4', $updatedDoc4);

        $this->assertEquals($createDate, $finalDoc4->getAttribute('$createdAt'));
        $this->assertEquals($updateDate, $finalDoc4->getAttribute('$updatedAt'));

        // Test 6: Create with updatedAt, update with createdAt
        $doc5 = $database->createDocument($collection, new Document([
            '$id' => 'doc5',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'doc5',
            '$updatedAt' => $date2
        ]));

        $this->assertNotEquals($date2, $doc5->getAttribute('$createdAt'));
        $this->assertEquals($date2, $doc5->getAttribute('$updatedAt'));

        $doc5->setAttribute('string', 'doc5_updated');
        $doc5->setAttribute('$createdAt', $date1);
        $updatedDoc5 = $database->updateDocument($collection, 'doc5', $doc5);

        $this->assertEquals($date1, $updatedDoc5->getAttribute('$createdAt'));
        $this->assertEquals($date2, $updatedDoc5->getAttribute('$updatedAt'));

        // Test 7: Create with both dates, update with different dates
        $doc6 = $database->createDocument($collection, new Document([
            '$id' => 'doc6',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'doc6',
            '$createdAt' => $date1,
            '$updatedAt' => $date2
        ]));

        $this->assertEquals($date1, $doc6->getAttribute('$createdAt'));
        $this->assertEquals($date2, $doc6->getAttribute('$updatedAt'));

        $doc6->setAttribute('string', 'doc6_updated');
        $doc6->setAttribute('$createdAt', $date3);
        $doc6->setAttribute('$updatedAt', $date3);
        $updatedDoc6 = $database->updateDocument($collection, 'doc6', $doc6);

        $this->assertEquals($date3, $updatedDoc6->getAttribute('$createdAt'));
        $this->assertEquals($date3, $updatedDoc6->getAttribute('$updatedAt'));

        // Test 8: Preserve dates disabled
        $database->setPreserveDates(false);

        $customDate = '2000-01-01T10:00:00.000+00:00';

        $doc7 = $database->createDocument($collection, new Document([
            '$id' => 'doc7',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'doc7',
            '$createdAt' => $customDate,
            '$updatedAt' => $customDate
        ]));

        $this->assertNotEquals($customDate, $doc7->getAttribute('$createdAt'));
        $this->assertNotEquals($customDate, $doc7->getAttribute('$updatedAt'));

        // Update with custom dates should also be ignored
        $doc7->setAttribute('string', 'updated');
        $doc7->setAttribute('$createdAt', $customDate);
        $doc7->setAttribute('$updatedAt', $customDate);
        $updatedDoc7 = $database->updateDocument($collection, 'doc7', $doc7);

        $this->assertNotEquals($customDate, $updatedDoc7->getAttribute('$createdAt'));
        $this->assertNotEquals($customDate, $updatedDoc7->getAttribute('$updatedAt'));

        // Test checking updatedAt updates even old document exists
        $database->setPreserveDates(true);
        $doc11 = $database->createDocument($collection, new Document([
            '$id' => 'doc11',
            '$permissions' => [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())],
            'string' => 'no_dates',
            '$createdAt' => $customDate
        ]));

        $newUpdatedAt = $doc11->getUpdatedAt();

        $newDoc11 = new Document([
            'string' => 'no_dates_update',
        ]);
        $updatedDoc7 = $database->updateDocument($collection, 'doc11', $newDoc11);
        $this->assertNotEquals($newUpdatedAt, $updatedDoc7->getAttribute('$updatedAt'));

        $database->setPreserveDates(false);
        $database->deleteCollection($collection);
    }

    public function testBulkDocumentDateOperations(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'bulk_date_operations';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128))->key);

        $database->setPreserveDates(true);

        $createDate = '2000-01-01T10:00:00.000+00:00';
        $updateDate = '2000-02-01T15:30:00.000+00:00';
        $permissions = [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())];

        // Test 1: Bulk create with different date configurations
        $documents = [
            new Document([
                '$id' => 'doc1',
                '$permissions' => $permissions,
                'string' => 'doc1',
                '$createdAt' => $createDate
            ]),
            new Document([
                '$id' => 'doc2',
                '$permissions' => $permissions,
                'string' => 'doc2',
                '$updatedAt' => $updateDate
            ]),
            new Document([
                '$id' => 'doc3',
                '$permissions' => $permissions,
                'string' => 'doc3',
                '$createdAt' => $createDate,
                '$updatedAt' => $updateDate
            ]),
            new Document([
                '$id' => 'doc4',
                '$permissions' => $permissions,
                'string' => 'doc4'
            ]),
            new Document([
                '$id' => 'doc5',
                '$permissions' => $permissions,
                'string' => 'doc5',
                '$createdAt' => null
            ]),
            new Document([
                '$id' => 'doc6',
                '$permissions' => $permissions,
                'string' => 'doc6',
                '$updatedAt' => null
            ])
        ];

        $database->createDocuments($collection, $documents);

        // Verify initial state
        foreach (['doc1', 'doc3'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($createDate, $doc->getAttribute('$createdAt'), "createdAt mismatch for $id");
        }

        foreach (['doc2', 'doc3'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($updateDate, $doc->getAttribute('$updatedAt'), "updatedAt mismatch for $id");
        }

        foreach (['doc4', 'doc5', 'doc6'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertNotEmpty($doc->getAttribute('$createdAt'), "createdAt missing for $id");
            $this->assertNotEmpty($doc->getAttribute('$updatedAt'), "updatedAt missing for $id");
        }

        // Test 2: Bulk update with custom dates
        $updateDoc = new Document([
            'string' => 'updated',
            '$createdAt' => $createDate,
            '$updatedAt' => $updateDate
        ]);
        $ids = [];
        foreach ($documents as $doc) {
            $ids[] = $doc->getId();
        }
        $count = $database->updateDocuments($collection, $updateDoc, [
            Query::equal('$id', $ids)
        ]);
        $this->assertEquals(6, $count);

        foreach (['doc1', 'doc3'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($createDate, $doc->getAttribute('$createdAt'), "createdAt mismatch for $id");
            $this->assertEquals($updateDate, $doc->getAttribute('$updatedAt'), "updatedAt mismatch for $id");
            $this->assertEquals('updated', $doc->getAttribute('string'), "string mismatch for $id");
        }

        foreach (['doc2', 'doc4','doc5','doc6'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertEquals($updateDate, $doc->getAttribute('$updatedAt'), "updatedAt mismatch for $id");
            $this->assertEquals('updated', $doc->getAttribute('string'), "string mismatch for $id");
        }

        // Test 3: Bulk update with preserve dates disabled
        $database->setPreserveDates(false);

        $customDate = 'should be ignored anyways so no error';
        $updateDocDisabled = new Document([
            'string' => 'disabled_update',
            '$createdAt' => $customDate,
            '$updatedAt' => $customDate
        ]);

        $countDisabled = $database->updateDocuments($collection, $updateDocDisabled);
        $this->assertEquals(6, $countDisabled);

        // Test 4: Bulk update with preserve dates re-enabled
        $database->setPreserveDates(true);

        $newDate = '2000-03-01T20:45:00.000+00:00';
        $updateDocEnabled = new Document([
            'string' => 'enabled_update',
            '$createdAt' => $newDate,
            '$updatedAt' => $newDate
        ]);

        $countEnabled = $database->updateDocuments($collection, $updateDocEnabled);
        $this->assertEquals(6, $countEnabled);

        $database->setPreserveDates(false);
        $database->deleteCollection($collection);
    }

    public function testCreateUpdateDocumentsMismatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        // with different set of attributes
        $colName = "docs_with_diff";
        $database->createCollection(Collection::create(id: $colName));
        $database->createAttribute($colName, Attribute::string(key: 'key', size: 50, required: true));
        $database->createAttribute($colName, Attribute::string(key: 'value', size: 50, default: 'value'));
        $permissions = [Permission::read(Role::any()), Permission::write(Role::any()),Permission::update(Role::any())];
        $docs =  [
            new Document([
                '$id' => 'doc1',
                'key' => 'doc1',
            ]),
            new Document([
                '$id' => 'doc2',
                'key' => 'doc2',
                'value' => 'test',
            ]),
            new Document([
                '$id' => 'doc3',
                '$permissions' => $permissions,
                'key' => 'doc3'
            ]),
        ];
        $this->assertEquals(3, $database->createDocuments($colName, $docs));
        // we should get only one document as read permission provided to the last document only
        $addedDocs = $database->find($colName);
        $this->assertCount(1, $addedDocs);
        $doc = $addedDocs[0];
        $this->assertEquals('doc3', $doc->getId());
        $this->assertNotEmpty($doc->getPermissions());
        $this->assertCount(3, $doc->getPermissions());

        $database->createDocument($colName, new Document([
            '$id' => 'doc4',
            '$permissions' => $permissions,
            'key' => 'doc4'
        ]));

        $this->assertEquals(2, $database->updateDocuments($colName, new Document(['key' => 'new doc'])));
        $doc = $database->getDocument($colName, 'doc4');
        $this->assertEquals('doc4', $doc->getId());
        $this->assertEquals('value', $doc->getAttribute('value'));

        $addedDocs = $database->find($colName);
        $this->assertCount(2, $addedDocs);
        foreach ($addedDocs as $doc) {
            $this->assertNotEmpty($doc->getPermissions());
            $this->assertCount(3, $doc->getPermissions());
            $this->assertEquals('value', $doc->getAttribute('value'));
        }
        $database->deleteCollection($colName);
    }

    public function testBypassStructureWithSupportForAttributes(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        // for schemaless the validation will be automatically skipped
        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collectionId = 'successive_update_single';

        $database->createCollection(Collection::create(id: $collectionId));
        $database->createAttribute($collectionId, Attribute::string(key: 'attrA', size: 50, required: true));
        $database->createAttribute($collectionId, Attribute::string(key: 'attrB', size: 50, required: true));

        // bypass required
        $database->setValidation(false);

        $permissions = [Permission::read(Role::any()), Permission::write(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
        $docs = $database->createDocuments($collectionId, [
            new Document(['attrA' => null,'attrB' => 'B','$permissions' => $permissions])
        ]);

        $docs = $database->find($collectionId);
        foreach ($docs as $doc) {
            $this->assertArrayHasKey('attrA', $doc->getAttributes());
            $this->assertNull($doc->getAttribute('attrA'));
            $this->assertEquals('B', $doc->getAttribute('attrB'));
        }
        // reset
        $database->setValidation(true);

        try {
            $database->createDocuments($collectionId, [
                new Document(['attrA' => null,'attrB' => 'B','$permissions' => $permissions])
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertInstanceOf(StructureException::class, $e);
        }

        $database->deleteCollection($collectionId);
    }

    public function testValidationGuardsWithNullRequired(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!$database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        // Base collection and attributes
        $collection = 'validation_guard_all';
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 32, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'age', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'value'));

        // 1) createDocument with null required should fail when validation enabled, pass when disabled
        try {
            $database->createDocument($collection, new Document([
                '$permissions' => [Permission::read(Role::any()), Permission::create(Role::any())],
                'name' => null,
                'age' => null,
            ]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertInstanceOf(StructureException::class, $e);
        }

        $database->setValidation(false);
        $doc = $database->createDocument($collection, new Document([
            '$id' => 'created-null',
            '$permissions' => [Permission::read(Role::any()), Permission::create(Role::any()), Permission::update(Role::any())],
            'name' => null,
            'age' => null,
        ]));
        $this->assertEquals('created-null', $doc->getId());
        $database->setValidation(true);

        // Seed a valid document for updates
        $valid = $database->createDocument($collection, new Document([
            '$id' => 'valid',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'ok',
            'age' => 10,
        ]));
        $this->assertEquals('valid', $valid->getId());

        // 2) updateDocument set required to null should fail when validation enabled, pass when disabled
        try {
            $database->updateDocument($collection, 'valid', new Document([
                'age' => null,
            ]));
            $this->fail('Failed to throw exception');
        } catch (Throwable $e) {
            $this->assertInstanceOf(StructureException::class, $e);
        }

        $database->setValidation(false);
        $updated = $database->updateDocument($collection, 'valid', new Document([
            'age' => null,
        ]));
        $this->assertNull($updated->getAttribute('age'));
        $database->setValidation(true);

        // Seed a few valid docs for bulk update
        for ($i = 0; $i < 2; $i++) {
            $database->createDocument($collection, new Document([
                '$id' => 'b' . $i,
                '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
                'name' => 'ok',
                'age' => 1,
            ]));
        }

        // 3) updateDocuments setting required to null should fail when validation enabled, pass when disabled
        if ($this->supportsBulkWrites()) {
            try {
                $database->updateDocuments($collection, new Document([
                    'name' => null,
                ]));
                $this->fail('Failed to throw exception');
            } catch (Throwable $e) {
                $this->assertInstanceOf(StructureException::class, $e);
            }

            $database->setValidation(false);
            $count = $database->updateDocuments($collection, new Document([
                'name' => null,
            ]));
            $this->assertGreaterThanOrEqual(3, $count); // at least the seeded docs are updated
            $database->setValidation(true);
        }

        // 4) upsertDocuments with an increase and a null required should fail when validation enabled, pass when disabled
        if ($database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            try {
                $database->upsertDocuments(
                    collection: $collection,
                    increase: 'value',
                    documents: [new Document([
                        '$id' => 'u1',
                        'name' => null, // required null
                        'value' => 1,
                    ])]
                );
                $this->fail('Failed to throw exception');
            } catch (Throwable $e) {
                $this->assertInstanceOf(StructureException::class, $e);
            }

            $database->setValidation(false);
            $ucount = $database->upsertDocuments(
                collection: $collection,
                increase: 'value',
                documents: [new Document([
                    '$id' => 'u1',
                    'name' => null,
                    'value' => 1,
                ])]
            );
            $this->assertEquals(1, $ucount);
            $database->setValidation(true);
        }

        // Cleanup
        $database->deleteCollection($collection);
    }

    /**
     * The roles holding create, update and delete permission on the document.
     *
     * @return array<string>
     */
    private function writeRoles(Document $document): array
    {
        return \array_unique(\array_intersect(
            $document->getPermissionsByType(PermissionType::Create),
            $document->getPermissionsByType(PermissionType::Update),
            $document->getPermissionsByType(PermissionType::Delete),
        ));
    }

    private function assertReadServedFromCache(Database $database, callable $read, string $message): void
    {
        $statements = $this->countStatements($database, $read);
        if ($statements !== null) {
            $this->assertSame(0, $statements, $message);
        }
    }

    private function assertReadReachesAdapter(Database $database, callable $read, string $message): void
    {
        $statements = $this->countStatements($database, $read);
        if ($statements !== null) {
            $this->assertGreaterThan(0, $statements, $message);
        }
    }

    /**
     * Statements the adapter ran for $read, or null when the adapter reports none to the profiler.
     */
    private function countStatements(Database $database, callable $read): ?int
    {
        if (! $database->getAdapter()->hasFeature(Feature\RawQuery::class)) {
            $read();

            return null;
        }

        $profiler = $database->setProfiling(true)->getProfiler();
        $this->assertNotNull($profiler);

        try {
            $profiler->reset();
            $read();

            return $profiler->getQueryCount();
        } finally {
            $database->setProfiling(false);
        }
    }

    public function testDropUnknownAttributes(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $permissions = [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('known', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'known', size: 128))->key);

        try {
            $database->createDocument(__FUNCTION__, new Document([
                '$id' => 'strict',
                '$permissions' => $permissions,
                'known' => 'kept',
                'unknown' => 'dropped',
            ]));
            $this->fail('Unknown attribute was accepted while dropping is disabled');
        } catch (StructureException $e) {
            $this->assertEquals('Invalid document structure: Unknown attribute: "unknown"', $e->getMessage());
        }

        $this->assertSame(false, $database->isDroppingUnknownAttributes());
        $database->setDropUnknownAttributes(true);
        $this->assertSame(true, $database->isDroppingUnknownAttributes());

        try {
            $collection = $database->getCollection(__FUNCTION__);
            $encoded = $database->encode($collection, new Document([
                '$id' => 'encoded',
                '$collection' => __FUNCTION__,
                'known' => 'kept',
                'unknown' => 'dropped',
            ]));
            $this->assertEquals('kept', $encoded->getAttribute('known'));
            $this->assertNull($encoded->getAttribute('unknown'), 'Unknown attribute survived encode');

            $created = $database->createDocument(__FUNCTION__, new Document([
                '$id' => 'lenient',
                '$permissions' => $permissions,
                'known' => 'kept',
                'unknown' => 'dropped',
            ]));

            $this->assertEquals('kept', $created->getAttribute('known'));
            $this->assertNull($created->getAttribute('unknown'), 'Unknown attribute survived the create');

            $database->purgeCachedDocument(__FUNCTION__, 'lenient');
            $stored = $database->getDocument(__FUNCTION__, 'lenient');
            $this->assertEquals('kept', $stored->getAttribute('known'));
            $this->assertNull($stored->getAttribute('unknown'), 'Unknown attribute reached storage on create');

            $updated = $database->updateDocument(__FUNCTION__, 'lenient', new Document([
                '$id' => 'lenient',
                '$permissions' => $permissions,
                'known' => 'changed',
                'unknown' => 'dropped',
            ]));

            $this->assertEquals('changed', $updated->getAttribute('known'));
            $this->assertNull($updated->getAttribute('unknown'), 'Unknown attribute survived the update');

            $database->purgeCachedDocument(__FUNCTION__, 'lenient');
            $stored = $database->getDocument(__FUNCTION__, 'lenient');
            $this->assertEquals('changed', $stored->getAttribute('known'));
            $this->assertNull($stored->getAttribute('unknown'), 'Unknown attribute reached storage on update');

            \usleep(5000);

            $unchanged = $database->updateDocument(__FUNCTION__, 'lenient', new Document([
                '$id' => 'lenient',
                '$permissions' => $permissions,
                'known' => 'changed',
                'unknown' => 'dropped',
            ]));

            $this->assertEquals(
                $stored->getUpdatedAt(),
                $unchanged->getUpdatedAt(),
                'A write carrying only a dropped attribute counted as a change'
            );
        } finally {
            $database->setDropUnknownAttributes(false);
        }

        $this->assertSame(false, $database->isDroppingUnknownAttributes());
    }

    /**
     * A column reaches _metadata before the release that declares it, which is the order a
     * rollout wants: the engine is ready before anything writes the key. The definition is read
     * with every column selected, so that column rides back on a document whose schema knows
     * nothing about it, and the schema operation that writes the definition back would fail
     * structure validation and roll its own DDL back with it. Metadata drops the key whatever
     * the flag says; the caller's own tables still keep it, because there it may be data they
     * sent and refusing the write tells them so.
     */
    public function testMetadataDropsUnknownAttributes(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('known', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'known', size: 128))->key);
        $this->assertSame(false, $database->isDroppingUnknownAttributes());

        $metadata = $database->encode(Database::collectionDefinition(), new Document([
            '$id' => __FUNCTION__,
            '$collection' => Database::METADATA,
            'name' => __FUNCTION__,
            'documentSecurity' => false,
            'unreleased' => 'dropped',
        ]));

        $this->assertEquals(__FUNCTION__, $metadata->getAttribute('name'));
        $this->assertNull($metadata->getAttribute('unreleased'), 'Metadata kept an attribute it does not declare');

        // The caller's own table is untouched by this: the attribute survives encode and the
        // write is refused, rather than discarded on the way through.
        $encoded = $database->encode($database->getCollection(__FUNCTION__), new Document([
            '$id' => 'strict',
            '$collection' => __FUNCTION__,
            'known' => 'kept',
            'unknown' => 'refused',
        ]));

        $this->assertEquals('refused', $encoded->getAttribute('unknown'), 'A caller-owned table dropped an attribute while dropping is disabled');

        try {
            $database->createDocument(__FUNCTION__, new Document([
                '$id' => 'strict',
                '$permissions' => [Permission::read(Role::any())],
                'known' => 'kept',
                'unknown' => 'refused',
            ]));
            $this->fail('Unknown attribute was accepted on a caller-owned table');
        } catch (StructureException $e) {
            $this->assertEquals('Invalid document structure: Unknown attribute: "unknown"', $e->getMessage());
        }

        $database->deleteCollection(__FUNCTION__);
    }

    /**
     * The rollout end to end: a patch script puts the column on _metadata before the release
     * that declares it, and a schema operation then has to survive reading it back. Without the
     * exemption the definition write fails structure validation and rolls its own DDL back.
     *
     * Only an engine with a fixed physical schema can hold the column this is about: one that
     * exists on the table while no document carries it. Mongo has no such notion, so there the
     * case cannot be staged at all. SQLite could stage it but not clear it up, because
     * deleteAttribute rebuilds a table from the stored definition row that _metadata has none
     * of, and _metadata is shared with every test after this one. The flag-independent branch
     * itself is covered on every adapter by testMetadataDropsUnknownAttributes.
     */
    public function testMetadataDropsUnknownAttributesOnSchemaUpdate(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();

        if (! $adapter->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        if (
            $adapter instanceof SQLite
            || $adapter instanceof Memory
            || $adapter instanceof Redis
            || $adapter instanceof Mongo
        ) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Short of __FUNCTION__: the engine caps a table name at 64 bytes and the suite's
        // per-run prefix leaves this method's name no room.
        $collectionId = 'metadataSchemaUpdate';

        $database->createCollection(Collection::create(id: $collectionId));
        $this->assertSame(false, $database->isDroppingUnknownAttributes());

        // What a patch script ahead of the release writes: the physical column alone. The
        // metadata schema is declared in code, so there is no stored definition to keep in step.
        $adapter->createAttribute(
            Database::METADATA,
            Attribute::string(key: 'unreleased', size: 1_000_000, filters: [Filter::Json]),
        );

        try {
            // Drop the cached definition, so the next read is the one that brings the column back.
            $database->purgeCachedDocument(Database::METADATA, $collectionId);

            // The read hands the column straight back, undeclared and all, because the adapter
            // selects every column. This is the document the schema operation writes back, so
            // without it arriving here there would be nothing for the exemption to strip.
            $this->assertTrue(
                $database->getCollection($collectionId)->offsetExists('unreleased'),
                'The undeclared column never reached the definition, so the case under test did not arise'
            );

            $this->assertSame(
                'known',
                $database->createAttribute($collectionId, Attribute::string(key: 'known', size: 128))->key,
                'A schema operation failed against a metadata table holding an undeclared column'
            );

            // The caller's own table is untouched by this: an attribute it does not declare is
            // still refused rather than discarded.
            try {
                $database->createDocument($collectionId, new Document([
                    '$id' => 'strict',
                    '$permissions' => [Permission::read(Role::any())],
                    'known' => 'kept',
                    'unknown' => 'refused',
                ]));
                $this->fail('Unknown attribute was accepted on a caller-owned table');
            } catch (StructureException $e) {
                $this->assertEquals('Invalid document structure: Unknown attribute: "unknown"', $e->getMessage());
            }
        } finally {
            $adapter->deleteAttribute(Database::METADATA, 'unreleased');
            $database->purgeCachedDocument(Database::METADATA, $collectionId);
        }

        $database->deleteCollection($collectionId);
    }

    public function testCreateDocumentWithBigIntType(): void
    {
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('bigint_signed', $database->createAttribute(__FUNCTION__, Attribute::bigInteger(key: 'bigint_signed', required: true))->key);
        $this->assertSame('bigint_unsigned', $database->createAttribute(__FUNCTION__, Attribute::bigInteger(key: 'bigint_unsigned', required: true, signed: false))->key);

        $document = $database->createDocument(__FUNCTION__, new Document([
            '$id' => 'bigint-type-doc',
            '$permissions' => [Permission::read(Role::any())],
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
        ]));

        $this->assertIsInt($document->getAttribute('bigint_signed'));
        $this->assertSame(-Database::MAX_BIG_INT, $document->getAttribute('bigint_signed'));
        $this->assertIsInt($document->getAttribute('bigint_unsigned'));
        $this->assertSame(Database::MAX_BIG_INT, $document->getAttribute('bigint_unsigned'));

        $results = $database->find(__FUNCTION__, [
            Query::equal('bigint_unsigned', [Database::MAX_BIG_INT]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('bigint-type-doc', $results[0]->getId());

        $database->deleteCollection(__FUNCTION__);
    }

    public function testBigIntScenariosWithFiltering(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::UnsignedBigInt)) {
            $this->markTestSkipped('Adapter does not support unsigned bigint');
        }

        $collection = 'bigint_scenarios_filters';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('signed_bigint', $database->createAttribute($collection, Attribute::bigInteger(key: 'signed_bigint', required: true))->key);
        $this->assertSame('unsigned_bigint', $database->createAttribute($collection, Attribute::bigInteger(key: 'unsigned_bigint', required: true, signed: false))->key);

        $collectionDoc = $database->getCollection($collection);
        $this->assertSame($collection, $collectionDoc->getId());

        $signedAttribute = null;
        $unsignedAttribute = null;
        foreach ($collectionDoc->attributes() as $attribute) {
            if ($attribute->key === 'signed_bigint') {
                $signedAttribute = $attribute;
            }
            if ($attribute->key === 'unsigned_bigint') {
                $unsignedAttribute = $attribute;
            }
        }

        $this->assertNotNull($signedAttribute);
        $this->assertNotNull($unsignedAttribute);
        $this->assertSame(0, $signedAttribute->toDocument()->getAttribute('size'));
        $this->assertSame(0, $unsignedAttribute->toDocument()->getAttribute('size'));

        $beyond32Bit = '2147483648';
        $signedMax = (string) \PHP_INT_MAX;
        $signedMin = (string) \PHP_INT_MIN;
        $unsignedValue = '18446744073709551615';

        $document = $database->createDocument($collection, new Document([
            '$id' => 'bigint-scenarios-doc',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'signed_bigint' => $beyond32Bit,
            'unsigned_bigint' => $unsignedValue,
        ]));

        $this->assertIsInt($document->getAttribute('signed_bigint'), 'A numeric string inside the signed range normalises to a PHP int');
        $this->assertSame((int) $beyond32Bit, $document->getAttribute('signed_bigint'));

        $this->assertIsString($document->getAttribute('unsigned_bigint'), 'A value past PHP_INT_MAX has to stay a string');
        $this->assertSame($unsignedValue, $document->getAttribute('unsigned_bigint'));

        $fetched = $database->getDocument($collection, $document->getId());
        $this->assertSame($unsignedValue, $fetched->getAttribute('unsigned_bigint'));

        $updated = $database->updateDocument($collection, $document->getId(), new Document([
            'signed_bigint' => $signedMax,
        ]));
        $this->assertIsInt($updated->getAttribute('signed_bigint'));
        $this->assertSame((int) $signedMax, $updated->getAttribute('signed_bigint'));

        $resultIntFilter = $database->find($collection, [
            Query::equal('signed_bigint', [(int) $signedMax]),
        ]);
        $this->assertCount(1, $resultIntFilter);
        $this->assertSame('bigint-scenarios-doc', $resultIntFilter[0]->getId());

        $resultStringFilter = $database->find($collection, [
            Query::equal('signed_bigint', [$signedMax]),
        ]);
        $this->assertCount(1, $resultStringFilter);
        $this->assertSame('bigint-scenarios-doc', $resultStringFilter[0]->getId());

        $resultUnsignedFilter = $database->find($collection, [
            Query::equal('unsigned_bigint', [$unsignedValue]),
        ]);
        $this->assertCount(1, $resultUnsignedFilter);
        $this->assertSame('bigint-scenarios-doc', $resultUnsignedFilter[0]->getId());

        $updatedMin = $database->updateDocument($collection, $document->getId(), new Document([
            'signed_bigint' => $signedMin,
        ]));
        $this->assertIsInt($updatedMin->getAttribute('signed_bigint'));
        $this->assertSame((int) $signedMin, $updatedMin->getAttribute('signed_bigint'));

        $database->deleteCollection($collection);
    }

    public function testWithSignedBigInt(): void
    {
        $database = $this->getDatabase();

        $collection = 'signed_bigint_only';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('signed_bigint', $database->createAttribute($collection, Attribute::bigInteger(key: 'signed_bigint', required: true))->key);

        $document = $database->createDocument($collection, new Document([
            '$id' => 'signed-bigint-doc',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'signed_bigint' => \PHP_INT_MAX,
        ]));

        $this->assertIsInt($document->getAttribute('signed_bigint'));
        $this->assertSame(\PHP_INT_MAX, $document->getAttribute('signed_bigint'));

        $updated = $database->updateDocument($collection, $document->getId(), new Document([
            'signed_bigint' => \PHP_INT_MIN,
        ]));

        $this->assertIsInt($updated->getAttribute('signed_bigint'));
        $this->assertSame(\PHP_INT_MIN, $updated->getAttribute('signed_bigint'));

        $results = $database->find($collection, [
            Query::equal('signed_bigint', [\PHP_INT_MIN]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('signed-bigint-doc', $results[0]->getId());

        $database->deleteCollection($collection);
    }

    public function testCreateUpdateBigIntAndIncrementDecrement(): void
    {
        $database = $this->getDatabase();

        $collection = 'bigint_update_increase_decrease';
        $database->createCollection(Collection::create(id: $collection));

        $this->assertSame('inc', $database->createAttribute($collection, Attribute::bigInteger(key: 'inc', required: true))->key);
        $this->assertSame('dec', $database->createAttribute($collection, Attribute::bigInteger(key: 'dec', required: true))->key);

        $document = $database->createDocument($collection, new Document([
            'inc' => 10,
            'dec' => 10,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
        ]));

        $this->assertIsInt($document->getAttribute('inc'));
        $this->assertSame(10, $document->getAttribute('inc'));

        $updated = $database->updateDocument($collection, $document->getId(), new Document([
            'inc' => 20,
        ]));
        $this->assertSame(20, $updated->getAttribute('inc'));

        $afterIncrease = $database->increaseDocumentAttribute($collection, $document->getId(), 'inc', 5, 30);
        $this->assertSame(25, $afterIncrease->getAttribute('inc'));

        $afterDecrease = $database->decreaseDocumentAttribute($collection, $document->getId(), 'dec', 3, 7);
        $this->assertSame(7, $afterDecrease->getAttribute('dec'));

        $database->deleteCollection($collection);
    }

    public function testCreateDocumentsIgnoreDuplicates(): void
    {
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'name', size: 128, required: true));

        $database->createDocuments(__FUNCTION__, [
            new Document([
                '$id' => 'doc1',
                'name' => 'Original A',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                ],
            ]),
            new Document([
                '$id' => 'doc2',
                'name' => 'Original B',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                ],
            ]),
        ]);

        try {
            $database->createDocuments(__FUNCTION__, [
                new Document([
                    '$id' => 'doc1',
                    'name' => 'Duplicate A',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::create(Role::any()),
                    ],
                ]),
            ]);
            $this->fail('Expected DuplicateException');
        } catch (DuplicateException $e) {
            $this->assertNotEmpty($e->getMessage());
        }

        $emittedIds = [];
        $collection = __FUNCTION__;
        $count = $database->ignoreDuplicates(function () use ($database, $collection, &$emittedIds) {
            return $database->createDocuments($collection, [
                new Document([
                    '$id' => 'doc1',
                    'name' => 'Duplicate A',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::create(Role::any()),
                    ],
                ]),
                new Document([
                    '$id' => 'doc3',
                    'name' => 'New C',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::create(Role::any()),
                    ],
                ]),
            ], onNext: function (Document $doc) use (&$emittedIds) {
                $emittedIds[] = $doc->getId();
            });
        });

        $this->assertSame(1, $count, 'A skipped duplicate is not counted as created');
        $this->assertSame(['doc3'], $emittedIds, 'A skipped duplicate is not handed to onNext');

        $doc1 = $database->getDocument(__FUNCTION__, 'doc1');
        $this->assertSame('Original A', $doc1->getAttribute('name'));

        $doc3 = $database->getDocument(__FUNCTION__, 'doc3');
        $this->assertSame('New C', $doc3->getAttribute('name'));

        $this->assertCount(3, $database->find(__FUNCTION__));

        $database->deleteCollection(__FUNCTION__);
    }

    public function testCreateDocumentsIgnoreAllDuplicates(): void
    {
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $database->createAttribute(__FUNCTION__, Attribute::string(key: 'name', size: 128, required: true));

        $database->createDocuments(__FUNCTION__, [
            new Document([
                '$id' => 'existing',
                'name' => 'Original',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                ],
            ]),
        ]);

        $emittedIds = [];
        $collection = __FUNCTION__;
        $count = $database->ignoreDuplicates(function () use ($database, $collection, &$emittedIds) {
            return $database->createDocuments($collection, [
                new Document([
                    '$id' => 'existing',
                    'name' => 'Duplicate',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::create(Role::any()),
                    ],
                ]),
            ], onNext: function (Document $doc) use (&$emittedIds) {
                $emittedIds[] = $doc->getId();
            });
        });

        $this->assertSame(0, $count, 'A skipped duplicate is not counted as created');
        $this->assertSame([], $emittedIds, 'A skipped duplicate is not handed to onNext');

        $doc = $database->getDocument(__FUNCTION__, 'existing');
        $this->assertSame('Original', $doc->getAttribute('name'));

        $this->assertCount(1, $database->find(__FUNCTION__));

        $database->deleteCollection(__FUNCTION__);
    }

    public function testCreateDocumentsSkipDuplicatesEmptyBatch(): void
    {
        $database = $this->getDatabase();

        $collection = 'skipDupEmpty';
        $database->createCollection(Collection::create(id: $collection));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 128, required: true));

        $count = $database->ignoreDuplicates(fn () => $database->createDocuments($collection, []));

        $this->assertSame(0, $count);
        $this->assertCount(0, $database->find($collection));

        $database->deleteCollection($collection);
    }

    public function testCreateDocumentsSkipDuplicatesNestedScope(): void
    {
        $database = $this->getDatabase();

        $collection = 'skipDupNested';
        $database->createCollection(Collection::create(id: $collection));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 128, required: true));

        $makeDoc = fn (string $id, string $name) => new Document([
            '$id' => $id,
            'name' => $name,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
            ],
        ]);

        $database->createDocuments($collection, [$makeDoc('seed', 'Seed')]);

        $countOuter = $database->ignoreDuplicates(function () use ($database, $collection, $makeDoc) {
            $countInner = $database->ignoreDuplicates(function () use ($database, $collection, $makeDoc) {
                return $database->createDocuments($collection, [
                    $makeDoc('seed', 'Dup'),
                    $makeDoc('innerNew', 'InnerNew'),
                ]);
            });
            $this->assertSame(1, $countInner);

            return $database->createDocuments($collection, [
                $makeDoc('seed', 'Dup2'),
                $makeDoc('outerNew', 'OuterNew'),
            ]);
        });
        $this->assertSame(1, $countOuter, 'Leaving the inner scope must keep the outer scope skipping duplicates');

        $thrown = null;
        try {
            $database->createDocuments($collection, [$makeDoc('seed', 'ShouldThrow')]);
        } catch (DuplicateException $e) {
            $thrown = $e;
        }
        $this->assertNotNull($thrown, 'Plain createDocuments after nested scopes should throw on duplicate');

        $all = $database->find($collection);
        $ids = \array_map(fn (Document $d) => $d->getId(), $all);
        \sort($ids);
        $this->assertSame(['innerNew', 'outerNew', 'seed'], $ids);

        $database->deleteCollection($collection);
    }

    public function testCreateDocumentsSkipDuplicatesLargeBatch(): void
    {
        $database = $this->getDatabase();

        $collection = 'skipDupLarge';
        $database->createCollection(Collection::create(id: $collection));
        $database->createAttribute($collection, Attribute::integer(key: 'idx', required: true));

        $seed = [];
        for ($i = 0; $i < 50; $i++) {
            $seed[] = new Document([
                '$id' => 'doc_'.$i,
                'idx' => $i,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                ],
            ]);
        }
        $database->createDocuments($collection, $seed);

        $batch = [];
        for ($i = 0; $i < 300; $i++) {
            $batch[] = new Document([
                '$id' => 'doc_'.$i,
                'idx' => $i + 1000,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                ],
            ]);
        }

        $emittedIds = [];
        $count = $database->ignoreDuplicates(function () use ($database, $collection, $batch, &$emittedIds) {
            return $database->createDocuments($collection, $batch, batchSize: 100, onNext: function (Document $doc) use (&$emittedIds) {
                $emittedIds[] = $doc->getId();
            });
        });

        $this->assertSame(250, $count, 'The 50 seeded ids are skipped and not counted');
        $this->assertCount(250, $emittedIds);
        $this->assertNotContains('doc_25', $emittedIds);

        $seedDoc = $database->getDocument($collection, 'doc_25');
        $this->assertSame(25, $seedDoc->getAttribute('idx'), 'An existing row must not be overwritten by its duplicate');

        $newDoc = $database->getDocument($collection, 'doc_100');
        $this->assertSame(1100, $newDoc->getAttribute('idx'));

        $this->assertSame(300, $database->count($collection));

        $database->deleteCollection($collection);
    }

    public function testCreateDocumentsSkipDuplicatesSecondCallSkipsAll(): void
    {
        $database = $this->getDatabase();

        $collection = 'skipDupSecond';
        $database->createCollection(Collection::create(id: $collection));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 128, required: true));

        $makeBatch = fn (string $name) => \array_map(
            fn (string $id) => new Document([
                '$id' => $id,
                'name' => $name,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                ],
            ]),
            ['a', 'b', 'c']
        );

        $firstCount = $database->ignoreDuplicates(
            fn () => $database->createDocuments($collection, $makeBatch('First'))
        );
        $this->assertSame(3, $firstCount);

        $emittedIds = [];
        $secondCount = $database->ignoreDuplicates(function () use ($database, $collection, $makeBatch, &$emittedIds) {
            return $database->createDocuments($collection, $makeBatch('Second'), onNext: function (Document $doc) use (&$emittedIds) {
                $emittedIds[] = $doc->getId();
            });
        });
        $this->assertSame(0, $secondCount, 'A batch of stored ids creates nothing');
        $this->assertSame([], $emittedIds);

        foreach (['a', 'b', 'c'] as $id) {
            $doc = $database->getDocument($collection, $id);
            $this->assertSame('First', $doc->getAttribute('name'), "Doc {$id} should not have been overwritten");
        }

        $database->deleteCollection($collection);
    }

    public function testCreateDocumentsSkipDuplicatesRelationships(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parent = 'skipDupParent';
        $child = 'skipDupChild';
        $permissions = [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $database->createCollection(Collection::create(id: $parent));
        $database->createCollection(Collection::create(id: $child));
        $database->createAttribute($parent, Attribute::string(key: 'name', size: 128, required: true));
        $database->createAttribute($child, Attribute::string(key: 'name', size: 128, required: true));
        $database->createRelationship($parent, Relationship::oneToMany(
            relatedCollection: $child,
            key: 'children',
        ));

        $database->createDocument($parent, new Document([
            '$id' => 'existingParent',
            'name' => 'ExistingParent',
            '$permissions' => $permissions,
            'children' => [
                new Document([
                    '$id' => 'existingChild',
                    'name' => 'ExistingChild',
                    '$permissions' => $permissions,
                ]),
            ],
        ]));

        $batch = [
            new Document([
                '$id' => 'existingParent',
                'name' => 'ShouldNotOverwrite',
                '$permissions' => $permissions,
                'children' => [
                    new Document([
                        '$id' => 'existingChild',
                        'name' => 'ExistingChild',
                        '$permissions' => $permissions,
                    ]),
                    new Document([
                        '$id' => 'retryChild',
                        'name' => 'RetryChild',
                        '$permissions' => $permissions,
                    ]),
                ],
            ]),
            new Document([
                '$id' => 'newParent',
                'name' => 'NewParent',
                '$permissions' => $permissions,
                'children' => [
                    new Document([
                        '$id' => 'newChild',
                        'name' => 'NewChild',
                        '$permissions' => $permissions,
                    ]),
                ],
            ]),
        ];

        $database->ignoreDuplicates(fn () => $database->createDocuments($parent, $batch));

        $existing = $database->getDocument($parent, 'existingParent');
        $this->assertFalse($existing->isEmpty());
        $this->assertSame('ExistingParent', $existing->getAttribute('name'));

        /** @var array<Document> $existingChildren */
        $existingChildren = $existing->getAttribute('children', []);
        $childIds = \array_map(fn (Document $d) => $d->getId(), $existingChildren);
        \sort($childIds);
        $this->assertSame(['existingChild', 'retryChild'], $childIds, 'A skipped parent must still receive its new children');

        $new = $database->getDocument($parent, 'newParent');
        $this->assertFalse($new->isEmpty());
        $this->assertSame('NewParent', $new->getAttribute('name'));
        /** @var array<Document> $newChildren */
        $newChildren = $new->getAttribute('children', []);
        $this->assertCount(1, $newChildren);
        $this->assertSame('newChild', $newChildren[0]->getId());

        $allChildren = $database->find($child);
        $allChildIds = \array_map(fn (Document $d) => $d->getId(), $allChildren);
        \sort($allChildIds);
        $this->assertSame(['existingChild', 'newChild', 'retryChild'], $allChildIds);

        $database->deleteCollection($parent);
        $database->deleteCollection($child);
    }

    public function testDateTimeArrayDocument(): void
    {
        $database = $this->getDatabase();

        $collection = 'datetime_array_doc';
        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('dates', $database->createAttribute($collection, Attribute::datetime(key: 'dates', array: true))->key);

        $d1 = '2000-01-01T10:00:00.000+00:00';
        $d2 = '2001-02-03T05:06:07.000+00:00';

        $database->createDocument($collection, new Document([
            '$id' => 'doc1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'dates' => [$d1, $d2],
        ]));

        $doc = $database->getDocument($collection, 'doc1');
        $dates = $doc->getAttribute('dates');
        $this->assertIsArray($dates);
        $this->assertCount(2, $dates);
        $this->assertSame($d1, $dates[0]);
        $this->assertSame($d2, $dates[1]);

        $found = $database->find($collection, [Query::equal('$id', ['doc1'])]);
        $this->assertCount(1, $found);
        $this->assertSame([$d1, $d2], $found[0]->getAttribute('dates'));

        $database->deleteCollection($collection);
    }

    /**
     * SQL adapters store columns under filter(attributeId). After getDocument + decode, and after
     * updateDocument (return value + refetch), the document must expose only schema ids, never the
     * filtered storage alias.
     */
    public function testDottedAttributeKeyGetDocumentExposesOnlySchemaKeys(): void
    {
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collectionId = 'dotkey_'.Id::unique();
        $attributeId = 'pb.e_DSS.FIRMWARE_VERSION';
        $filteredStorageKey = $database->getAdapter()->filter($attributeId);

        $database->createCollection(Collection::create(id: $collectionId));
        $this->assertSame($attributeId, $database->createAttribute($collectionId, Attribute::string(key: $attributeId, size: 128))->key);

        $database->createDocument($collectionId, new Document([
            '$id' => 'dev1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]));

        $assertOnlySchemaKeys = function (Document $document, ?string $expected) use ($attributeId, $filteredStorageKey): void {
            $this->assertSame($expected, $document->getAttribute($attributeId));
            $this->assertArrayNotHasKey($filteredStorageKey, $document->getAttributes());
            $userKeys = \array_keys($document->getAttributes());
            \sort($userKeys);
            $this->assertSame([$attributeId], $userKeys);
        };

        $doc = $database->getDocument($collectionId, 'dev1');
        $this->assertSame('dev1', $doc->getId());
        $assertOnlySchemaKeys($doc, null);

        $updated = $database->updateDocument($collectionId, 'dev1', new Document([
            $attributeId => '1.0.0',
        ]));
        $assertOnlySchemaKeys($updated, '1.0.0');
        $assertOnlySchemaKeys($database->getDocument($collectionId, 'dev1'), '1.0.0');

        $updated = $database->updateDocument($collectionId, 'dev1', new Document([
            $attributeId => '2.0.0',
        ]));
        $assertOnlySchemaKeys($updated, '2.0.0');
        $assertOnlySchemaKeys($database->getDocument($collectionId, 'dev1'), '2.0.0');

        $database->deleteCollection($collectionId);
    }

    /**
     * A batch insert stamps every row with the same `$createdAt`, so ordering by that timestamp
     * alone leaves the order of those rows to the tie break Database::find() appends. The tie
     * break follows the direction of the leading timestamp, so a descending order returns the
     * batch newest-inserted first.
     */
    public function testFindOrderByCreateDateTieBreak(): void
    {
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'tieBreak', attributes: [
            Attribute::string(key: 'name', size: 128, required: true),
        ], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ], documentSecurity: false));

        $documents = [];
        foreach (['alpha', 'bravo', 'charlie'] as $name) {
            $documents[] = new Document([
                'name' => $name,
                '$permissions' => [Permission::read(Role::any())],
            ]);
        }

        $this->assertSame(3, $database->createDocuments('tieBreak', $documents));

        $created = $database->find('tieBreak', [Query::orderAsc('$sequence')]);
        $this->assertCount(3, $created);

        $this->assertSame($created[0]->getCreatedAt(), $created[2]->getCreatedAt(), 'The batch must share one timestamp, otherwise the tie break is never consulted');

        $descending = $database->find('tieBreak', [Query::orderDesc('$createdAt')]);
        $this->assertSame(
            [$created[2]->getSequence(), $created[1]->getSequence(), $created[0]->getSequence()],
            \array_map(fn (Document $document) => $document->getSequence(), $descending)
        );

        $ascending = $database->find('tieBreak', [Query::orderAsc('$createdAt')]);
        $this->assertSame(
            [$created[0]->getSequence(), $created[1]->getSequence(), $created[2]->getSequence()],
            \array_map(fn (Document $document) => $document->getSequence(), $ascending)
        );

        $byName = $database->find('tieBreak', [
            Query::orderDesc('$createdAt'),
            Query::orderAsc('name'),
        ]);
        $this->assertSame(
            ['alpha', 'bravo', 'charlie'],
            \array_map(fn (Document $document) => $document->getAttribute('name'), $byName),
            'The tie break sits behind the caller\'s own order, so name still decides the rows the timestamp ties'
        );

        $database->deleteCollection('tieBreak');
    }

    public function testIntegersBeyondInt32(): void
    {
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__, attributes: [
            Attribute::integer(key: 'amount', width: IntegerWidth::Bits64, required: true),
            Attribute::integer(key: 'amounts', width: IntegerWidth::Bits64, required: true, array: true),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
        ], documentSecurity: false));

        $database->createDocument(__FUNCTION__, new Document([
            '$id' => 'row1',
            'amount' => 2000000000,
            'amounts' => [-3408048000, -42, 3408048000, Database::MAX_BIG_INT],
        ]));
        $database->createDocument(__FUNCTION__, new Document([
            '$id' => 'row2',
            'amount' => 2000000000,
            'amounts' => [-42],
        ]));

        $paths = [
            'getDocument' => $database->getDocument(__FUNCTION__, 'row1'),
            'find' => $database->find(__FUNCTION__, [Query::equal('$id', ['row1'])])[0],
        ];

        foreach ($paths as $path => $document) {
            $this->assertIsInt($document->getAttribute('amount'), $path.' returned a non-int scalar');

            $amounts = $document->getAttribute('amounts');
            $this->assertIsArray($amounts);
            foreach ($amounts as $index => $amount) {
                $this->assertIsInt($amount, $path.' returned a non-int at amounts['.$index.']');
            }

            $this->assertSame([-3408048000, -42, 3408048000, Database::MAX_BIG_INT], $amounts);

            $this->assertSame(
                '{"amount":2000000000,"amounts":[-3408048000,-42,3408048000,'.Database::MAX_BIG_INT.']}',
                \json_encode([
                    'amount' => $document->getAttribute('amount'),
                    'amounts' => $amounts,
                ]),
                $path.' did not serialise as plain JSON numbers'
            );
        }

        $sum = $database->sum(__FUNCTION__, 'amount');
        $this->assertIsInt($sum, 'A total past int32 must come back as a native integer');
        $this->assertSame(4000000000, $sum);

        $database->deleteCollection(__FUNCTION__);
    }

    public function testInvalidCreatedAndUpdatedAtThrowStructureException(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'invalid_date_attributes';

        $database->createCollection(Collection::create(id: $collection));
        $this->assertSame('string', $database->createAttribute($collection, Attribute::string(key: 'string', size: 128))->key);

        $database->setPreserveDates(true);

        try {
            $invalidDate = '10000-01-01T00:00:00.000+00:00';

            try {
                $database->createDocument($collection, new Document([
                    '$id' => 'doc1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    '$createdAt' => $invalidDate,
                ]));
                $this->fail('Expected StructureException for invalid $createdAt');
            } catch (Throwable $e) {
                $this->assertInstanceOf(StructureException::class, $e);
            }

            $database->createDocument($collection, new Document([
                '$id' => 'doc2',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                ],
                'string' => 'x',
            ]));

            try {
                $database->updateDocument($collection, 'doc2', new Document([
                    '$updatedAt' => $invalidDate,
                ]));
                $this->fail('Expected StructureException for invalid $updatedAt');
            } catch (Throwable $e) {
                $this->assertInstanceOf(StructureException::class, $e);
            }
        } finally {
            $database->setPreserveDates(false);
            $database->deleteCollection($collection);
        }
    }

    /**
     * When a document's UID changes on update, its permission rows must follow the new UID.
     * Otherwise the old rows are orphaned and the renamed document is left with no permissions,
     * even when the permission set itself was not changed.
     */
    public function testUpdateDocumentChangeIdMigratesPermissions(): void
    {
        $database = $this->getDatabase();
        $auth = $database->getAuthorization();

        $collection = 'update_change_id_perms';

        try {
            $database->createCollection(Collection::create(id: $collection, attributes: [
                Attribute::string(key: 'name', size: 128),
            ], permissions: [], documentSecurity: true));

            $document = $auth->skip(fn () => $database->createDocument($collection, new Document([
                '$id' => 'old_id',
                'name' => 'test',
                '$permissions' => [
                    Permission::read(Role::user('alice')),
                    Permission::update(Role::user('alice')),
                    Permission::delete(Role::user('alice')),
                ],
            ])));
            $this->assertSame('old_id', $document->getId());

            $auth->addRole(Role::user('alice')->toString());
            $visible = $database->find($collection);
            $this->assertCount(1, $visible, 'As alice the document is visible through the permission rows');

            $renamed = $auth->skip(fn () => $database->updateDocument($collection, 'old_id', new Document(\array_merge(
                $document->getArrayCopy(),
                ['$id' => 'new_id'],
            ))));
            $this->assertSame('new_id', $renamed->getId());

            $this->assertTrue($auth->skip(fn () => $database->getDocument($collection, 'old_id'))->isEmpty());

            $newDoc = $auth->skip(fn () => $database->getDocument($collection, 'new_id'));
            $this->assertFalse($newDoc->isEmpty());
            $this->assertContains(Permission::read(Role::user('alice')), $newDoc->getPermissions());

            $found = $database->find($collection);
            $this->assertCount(1, $found, 'The permission rows must have migrated to the new UID, otherwise the row is unreadable');
            $this->assertSame('new_id', $found[0]->getId());

            $rekeyed = $auth->skip(fn () => $database->updateDocument($collection, 'new_id', new Document(\array_merge(
                $newDoc->getArrayCopy(),
                [
                    '$id' => 'final_id',
                    '$permissions' => [
                        Permission::read(Role::user('bob')),
                        Permission::read(Role::user('bob')),
                        Permission::update(Role::user('bob')),
                        Permission::delete(Role::user('bob')),
                    ],
                ],
            ))));
            $this->assertSame('final_id', $rekeyed->getId());

            $this->assertTrue($auth->skip(fn () => $database->getDocument($collection, 'new_id'))->isEmpty());

            $finalDoc = $auth->skip(fn () => $database->getDocument($collection, 'final_id'));
            $this->assertFalse($finalDoc->isEmpty());
            $this->assertContains(Permission::read(Role::user('bob')), $finalDoc->getPermissions());
            $this->assertNotContains(Permission::read(Role::user('alice')), $finalDoc->getPermissions());

            $foundAsAlice = $database->find($collection);
            $this->assertCount(0, $foundAsAlice, 'The removed permission rows must be gone');

            $auth->addRole(Role::user('bob')->toString());
            $foundAsBob = $database->find($collection);
            $this->assertCount(1, $foundAsBob, 'The added permission rows must land under the new UID');
            $this->assertSame('final_id', $foundAsBob[0]->getId());
        } finally {
            $auth->removeRole(Role::user('alice')->toString());
            $auth->removeRole(Role::user('bob')->toString());

            $auth->skip(fn () => $database->deleteCollection($collection));
        }
    }

    public function testArrayContainsQueriesOnScalarArrays(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'array_contains_scalars';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'labels', size: 32, array: true),
                Attribute::integer(key: 'numbers', array: true),
                Attribute::double(key: 'scores', array: true),
                Attribute::boolean(key: 'flags', array: true),
            ],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
            ],
            documentSecurity: false,
        ));

        try {
            $documents = [
                't1' => ['labels' => ['a', 'b'], 'numbers' => [1, 2], 'scores' => [0.1, 1.5], 'flags' => [true]],
                't2' => ['labels' => ['c'], 'numbers' => [3], 'scores' => [2.5], 'flags' => [false]],
                't3' => ['labels' => [], 'numbers' => [], 'scores' => [], 'flags' => []],
                't4' => ['labels' => ['é', 'q"x', '1'], 'numbers' => [10], 'scores' => [], 'flags' => []],
                't5' => [],
            ];
            foreach ($documents as $id => $attributes) {
                $database->createDocument($collection, new Document(['$id' => $id, ...$attributes]));
            }

            $cases = [
                'containsAny strings' => [Query::containsAny('labels', ['a', 'c']), ['t1', 't2']],
                'containsAny a non-ASCII string' => [Query::containsAny('labels', ['é']), ['t4']],
                'containsAny a string with a double quote' => [Query::containsAny('labels', ['q"x']), ['t4']],
                'containsAny a numeric string' => [Query::containsAny('labels', ['1']), ['t4']],
                'containsAny integers' => [Query::containsAny('numbers', [2, 3]), ['t1', 't2']],
                'containsAny doubles' => [Query::containsAny('scores', [0.1, 2.5]), ['t1', 't2']],
                'containsAny true' => [Query::containsAny('flags', [true]), ['t1']],
                'containsAny false' => [Query::containsAny('flags', [false]), ['t2']],
                'containsAny no element' => [Query::containsAny('labels', ['z']), []],
                'containsAll every string present' => [Query::containsAll('labels', ['a', 'b']), ['t1']],
                'containsAll one string missing' => [Query::containsAll('labels', ['a', 'c']), []],
                'containsAll non-ASCII and quoted strings' => [Query::containsAll('labels', ['é', 'q"x']), ['t4']],
                'containsAll integers' => [Query::containsAll('numbers', [1, 2]), ['t1']],
                'containsAll doubles' => [Query::containsAll('scores', [0.1, 1.5]), ['t1']],
                'containsAll a boolean' => [Query::containsAll('flags', [false]), ['t2']],
                'notContains a string' => [Query::notContains('labels', ['a']), ['t2', 't3', 't4']],
                'notContains any of several strings' => [Query::notContains('labels', ['a', 'c']), ['t3', 't4']],
                'notContains a non-ASCII string' => [Query::notContains('labels', ['é']), ['t1', 't2', 't3']],
                'notContains an integer' => [Query::notContains('numbers', [1]), ['t2', 't3', 't4']],
                'notContains a double' => [Query::notContains('scores', [2.5]), ['t1', 't3', 't4']],
                'notContains a boolean' => [Query::notContains('flags', [true]), ['t2', 't3', 't4']],
                'contains a string' => [new Query(Method::Contains, 'labels', ['a']), ['t1']],
                'contains integers' => [new Query(Method::Contains, 'numbers', [3, 10]), ['t2', 't4']],
            ];
            foreach ($cases as $case => [$query, $expected]) {
                $countQuery = clone $query;
                $ids = \array_map(
                    fn (Document $document): string => $document->getId(),
                    $database->find($collection, [$query]),
                );
                \sort($ids);

                $this->assertSame($expected, $ids, $case);
                $this->assertSame(\count($expected), $database->count($collection, [$countQuery]), $case);
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    /**
     * A json value stored with a non-string permission (7.x accepted it) stays readable cold and
     * cached, through find(), and does not block an update of another attribute.
     */
    public function testStoredJsonValueWithANonStringPermissionStaysReadable(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'stored_json_permissions';

        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'name', size: 64),
                Attribute::string(key: 'prefs', size: 1024, filters: [Filter::Json]),
            ],
            permissions: [Permission::read(Role::any()), Permission::update(Role::any())],
            documentSecurity: false,
        ));

        try {
            $database->getAuthorization()->skip(fn (): Document => $database->getAdapter()->createDocument($database->getCollection($collection), new Document([
                '$id' => 'legacy',
                ...($database->hasSharedTables() ? ['$tenant' => $database->getTenant()] : []),
                '$permissions' => [],
                '$createdAt' => DateTime::now(),
                '$updatedAt' => DateTime::now(),
                'name' => 'Ada',
                'prefs' => '{"$id":"x","$permissions":["read(\\"any\\")",42],"theme":"dark"}',
            ])));

            foreach (['cold', 'cached'] as $read) {
                $prefs = $database->getDocument($collection, 'legacy')->getAttribute('prefs');
                $this->assertInstanceOf(Document::class, $prefs, $read);
                $this->assertSame('dark', $prefs->getAttribute('theme'), $read);
                $this->assertSame([Permission::read(Role::any())], $prefs->getPermissions(), $read);
            }

            $found = $database->find($collection);
            $this->assertCount(1, $found);
            $this->assertInstanceOf(Document::class, $found[0]->getAttribute('prefs'));

            $renamed = $database->updateDocument($collection, 'legacy', new Document(['name' => 'Grace']));
            $this->assertSame('Grace', $renamed->getAttribute('name'));
            $this->assertSame('Grace', $database->getDocument($collection, 'legacy')->getAttribute('name'));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testSkipDuplicatesNeverGrantsAnExistingDocument(): void
    {
        $database = $this->getDatabase();
        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $collection = 'skipDupGrants';

        $database->createCollection(Collection::create(
            id: $collection,
            permissions: [Permission::create(Role::any())],
            documentSecurity: true,
        ));
        $database->createAttribute($collection, Attribute::integer(key: 'rank', required: true));

        $readableIds = fn (): array => \array_map(
            fn (Document $document): string => $document->getId(),
            $database->find($collection, [Query::orderAsc('$id')]),
        );

        try {
            $database->createDocument($collection, new Document([
                '$id' => 'existing',
                '$permissions' => [Permission::read(Role::user('alice'))],
                'rank' => 5,
            ]));

            $emittedIds = [];
            $created = $database->ignoreDuplicates(function () use ($database, $collection, &$emittedIds): int {
                return $database->createDocuments($collection, [
                    new Document([
                        '$id' => 'existing',
                        '$permissions' => [Permission::read(Role::any())],
                        'rank' => 7,
                    ]),
                    new Document([
                        '$id' => 'fresh',
                        '$permissions' => [Permission::read(Role::any())],
                        'rank' => 3,
                    ]),
                ], onNext: function (Document $document) use (&$emittedIds): void {
                    $emittedIds[] = $document->getId();
                });
            });

            $this->assertSame(1, $created, 'A skipped duplicate is not counted as created');
            $this->assertSame(['fresh'], $emittedIds, 'A skipped duplicate is not handed to onNext');

            $authorization->cleanRoles();
            $authorization->addRole(Role::any()->toString());

            $this->assertSame(['fresh'], $readableIds(), 'A guest must not find a document only alice may read');
            $this->assertSame(1, $database->count($collection), 'A guest must not count a document only alice may read');
            $this->assertSame(3, (int) $database->sum($collection, 'rank'), 'A guest must not sum a document only alice may read');
            $this->assertTrue($database->getDocument($collection, 'existing')->isEmpty());

            $authorization->addRole(Role::user('alice')->toString());

            $this->assertSame(['existing', 'fresh'], $readableIds());
            $existing = $database->getDocument($collection, 'existing');
            $this->assertSame(5, $existing->getAttribute('rank'), 'The stored document is not overwritten');
            $this->assertSame([Permission::read(Role::user('alice'))], $existing->getPermissions());
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }
            $database->deleteCollection($collection);
        }
    }

    public function testSkipDuplicatesStillThrowsUniqueForAnotherUniqueIndex(): void
    {
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexUnique)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'skipDupUnique';
        $permissions = [Permission::read(Role::any())];
        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'slug', size: 64, required: true));
        $database->createIndex($collection, Index::unique(key: 'slugUnique', attributes: ['slug'], lengths: [64]));

        try {
            $database->createDocument($collection, new Document(['$id' => 'taken', '$permissions' => $permissions, 'slug' => 'shared']));

            $created = null;
            $thrown = null;
            try {
                $created = $database->ignoreDuplicates(fn (): int => $database->createDocuments($collection, [
                    new Document(['$id' => 'colliding', '$permissions' => $permissions, 'slug' => 'shared']),
                ]));
            } catch (DuplicateException $exception) {
                $thrown = $exception;
            }

            if ($this->skipsOnlyStoredIds($database)) {
                $this->assertInstanceOf(UniqueException::class, $thrown, 'PostgreSQL and MongoDB skip only a stored id, so a new id colliding on another unique index throws');
                $this->assertNull($created);
            } else {
                $this->assertNull($thrown, 'MariaDB, MySQL, SQLite, Memory and Redis cannot name the index to ignore and skip the row');
                $this->assertSame(0, $created);
            }

            $this->assertTrue($database->getDocument($collection, 'colliding')->isEmpty());
            $this->assertSame('shared', $database->getDocument($collection, 'taken')->getAttribute('slug'));
            $this->assertSame(1, $database->count($collection));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    /**
     * Whether the engine behind the database, pooled or not, can skip a stored id without
     * skipping other unique collisions.
     */
    private function skipsOnlyStoredIds(Database $database): bool
    {
        $adapter = $database->getAdapter();
        if ($adapter instanceof Mongo) {
            return true;
        }

        $driver = $adapter->getDriver();

        return ($driver instanceof PDO || $driver instanceof DatabasePDO)
            && $driver->getAttribute(PDO::ATTR_DRIVER_NAME) === 'pgsql';
    }

    public function testStringThatReadsLikeWktRoundTripsUnchanged(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $spatial = $database->getAdapter()->hasFeature(Feature\Spatial::class);
        $upserts = $database->getAdapter()->hasFeature(Feature\Upserts::class);
        $position = [3.0, 4.0];
        $answers = [
            'point' => 'POINT(1 2)',
            'point with trailing text' => 'POINT(1 2) is my answer',
            'linestring' => 'LINESTRING(0 0,1 1)',
            'polygon' => 'POLYGON((0 0,1 1,1 0,0 0))',
            'lowercase point' => 'point (1 2)',
        ];

        $attributes = [Attribute::string(key: 'answer', size: 255)];
        if ($spatial) {
            $attributes[] = Attribute::point(key: 'position', required: true);
        }

        $collection = 'wkt_text_round_trip';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: $attributes,
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            documentSecurity: false,
        ));

        $document = function (string $id, ?string $answer) use ($spatial, $position): Document {
            $attributes = ['$id' => $id, 'answer' => $answer];
            if ($spatial) {
                $attributes['position'] = $position;
            }

            return new Document($attributes);
        };

        $assertStored = function (string $id, ?string $answer, string $case) use ($database, $collection, $spatial, $position): void {
            $stored = $database->getDocument($collection, $id);
            $this->assertSame($answer, $stored->getAttribute('answer'), $case);
            if ($spatial) {
                $this->assertEquals($position, $stored->getAttribute('position'), $case);
            }
            if ($answer !== null) {
                $found = $database->find($collection, [Query::equal('answer', [$answer]), Query::equal('$id', [$id])]);
                $this->assertCount(1, $found, $case.' is stored as the text itself');
            }
        };

        try {
            foreach ($answers as $case => $answer) {
                $single = 'single_'.\str_replace(' ', '_', $case);
                $created = $database->createDocument($collection, $document($single, $answer));
                $this->assertSame($answer, $created->getAttribute('answer'), 'createDocument '.$case);
                $assertStored($single, $answer, 'createDocument '.$case);

                $database->updateDocument($collection, $single, new Document(['answer' => 'plain '.$answer]));
                $assertStored($single, 'plain '.$answer, 'updateDocument away from '.$case);
                $database->updateDocument($collection, $single, new Document(['answer' => $answer]));
                $assertStored($single, $answer, 'updateDocument '.$case);

                $batch = 'batch_'.\str_replace(' ', '_', $case);
                $count = $database->createDocuments($collection, [
                    $document($batch, $answer),
                    $document($batch.'_plain', 'plain text'),
                    $document($batch.'_null', null),
                ]);
                $this->assertSame(3, $count, 'createDocuments '.$case);
                $assertStored($batch, $answer, 'createDocuments '.$case);
                $assertStored($batch.'_plain', 'plain text', 'createDocuments sibling of '.$case);
                $assertStored($batch.'_null', null, 'createDocuments null sibling of '.$case);

                $database->updateDocuments($collection, new Document(['answer' => $answer]), [
                    Query::equal('$id', [$batch.'_plain', $batch.'_null']),
                ]);
                $assertStored($batch.'_plain', $answer, 'updateDocuments '.$case);
                $assertStored($batch.'_null', $answer, 'updateDocuments '.$case);

                if ($upserts) {
                    $upserted = 'upsert_'.\str_replace(' ', '_', $case);
                    $database->upsertDocuments($collection, [
                        $document($upserted, $answer),
                        $document($batch, 'plain text'),
                    ]);
                    $assertStored($upserted, $answer, 'upsertDocuments insert '.$case);
                    $assertStored($batch, 'plain text', 'upsertDocuments update beside '.$case);

                    $database->upsertDocuments($collection, [$document($batch, $answer)]);
                    $assertStored($batch, $answer, 'upsertDocuments update '.$case);
                }
            }

            if ($spatial) {
                try {
                    $database->createDocument($collection, new Document(['$id' => 'not_a_point', 'answer' => 'x', 'position' => 'not a point']));
                    $this->fail('A point attribute given text that is not WKT is refused');
                } catch (StructureException $error) {
                    $this->assertStringContainsString('position', $error->getMessage());
                }
                $this->assertTrue($database->getDocument($collection, 'not_a_point')->isEmpty());
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testIncreasingAnUnsetOptionalNumberStoresIt(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = 'unset_optional_numbers';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: $database->getAdapter()->supports(Capability::DefinedAttributes)
                ? [
                    Attribute::integer(key: 'visits', required: false),
                    Attribute::integer(key: 'capped', required: false),
                    Attribute::integer(key: 'excluded', required: false),
                    Attribute::double(key: 'balance', required: false),
                    Attribute::double(key: 'floored', required: false),
                ]
                : [],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ));

        try {
            $database->createDocument($collection, new Document([Document::ID => 'unset']));

            $database->increaseDocumentAttribute($collection, 'unset', 'visits', 3);
            $database->increaseDocumentAttribute($collection, 'unset', 'capped', 4, max: 10);
            $database->decreaseDocumentAttribute($collection, 'unset', 'balance', 1.5);
            $database->decreaseDocumentAttribute($collection, 'unset', 'floored', 2.5, min: -10);
            $database->getAdapter()->increaseDocumentAttribute($database->getCollection($collection), 'unset', 'excluded', 5, DateTime::now(), max: -1);

            $stored = $database->getDocument($collection, 'unset');
            $this->assertSame(3, $stored->getAttribute('visits'));
            $this->assertSame(4, $stored->getAttribute('capped'));
            $this->assertSame(-1.5, $stored->getAttribute('balance'));
            $this->assertSame(-2.5, $stored->getAttribute('floored'));
            $this->assertNull($stored->getAttribute('excluded'), 'A bound that excludes zero must leave an unset number unset');

            foreach (['visits' => 3, 'capped' => 4, 'balance' => -1.5, 'floored' => -2.5] as $attribute => $value) {
                $this->assertSame(1, $database->count($collection, [Query::equal($attribute, [$value])]), "'{$attribute}' must be stored as {$value}");
            }

            $database->increaseDocumentAttribute($collection, 'unset', 'capped', 6, max: 10);
            $this->assertSame(10, $database->getDocument($collection, 'unset')->getAttribute('capped'));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testFilteredCountAndSumIssueFlatStatements(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\RawQuery::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'flat_aggregates';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'category', size: 16),
                Attribute::integer(key: 'price'),
            ],
            permissions: [Permission::create(Role::any())],
            documentSecurity: true,
        ));

        try {
            foreach ([
                ['f1', 'a', 10, Role::any()],
                ['f2', 'a', 20, Role::any()],
                ['f3', 'a', 30, Role::user('flat_aggregates_other')],
                ['f4', 'b', 40, Role::any()],
                ['f5', 'a', 50, Role::any()],
            ] as [$id, $category, $price, $reader]) {
                $database->createDocument($collection, new Document([
                    '$id' => $id,
                    '$permissions' => [Permission::read($reader)],
                    'category' => $category,
                    'price' => $price,
                ]));
            }

            $filter = [Query::equal('category', ['a'])];
            $table = $database->getNamespace().'_'.$collection;

            [$count, $statements] = $this->statementsOn($database, $table, fn (): int => $database->count($collection, $filter));
            $this->assertSame(3, $count);
            $this->assertCount(1, $statements, \implode("\n", $statements));
            $this->assertStringNotContainsString('table_count', $statements[0]);
            $this->assertStringNotContainsString('FROM (SELECT', $statements[0]);

            [$sum, $statements] = $this->statementsOn($database, $table, fn (): int|float => $database->sum($collection, 'price', $filter));
            $this->assertEquals(80, $sum);
            $this->assertCount(1, $statements, \implode("\n", $statements));
            $this->assertStringNotContainsString('table_count', $statements[0]);
            $this->assertStringNotContainsString('FROM (SELECT', $statements[0]);

            [$bounded, $statements] = $this->statementsOn($database, $table, fn (): int => $database->count($collection, $filter, 2));
            $this->assertSame(2, $bounded);
            $this->assertCount(1, $statements);
            $this->assertStringContainsString('table_count', $statements[0], 'a bound on the rows keeps the derived table');

            $this->assertSame(0, $database->count($collection, [Query::equal('category', ['c'])]));
            $this->assertEquals(0, $database->sum($collection, 'price', [Query::equal('category', ['c'])]));
            $this->assertSame(4, $database->getAuthorization()->skip(fn (): int => $database->count($collection, $filter)));
        } finally {
            $database->getAuthorization()->skip(fn () => $database->deleteCollection($collection));
        }
    }

    public function testUnaliasedBitwiseAggregatesOfAnEmptySetAreNull(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBitwiseAggregates()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'bitwise_unaliased';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'category', size: 16),
                Attribute::integer(key: 'flags'),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        try {
            foreach ([['b1', 'a', 6], ['b2', 'a', 3]] as [$id, $category, $flags]) {
                $database->createDocument($collection, new Document([
                    '$id' => $id,
                    '$permissions' => [Permission::read(Role::any())],
                    'category' => $category,
                    'flags' => $flags,
                ]));
            }

            $aggregates = [
                'bitAnd' => static fn (string $alias = ''): Query => Query::bitAnd('flags', $alias),
                'bitOr' => static fn (string $alias = ''): Query => Query::bitOr('flags', $alias),
                'bitXor' => static fn (string $alias = ''): Query => Query::bitXor('flags', $alias),
            ];
            foreach ($aggregates as $method => $aggregate) {
                $empty = $database->aggregate($collection, [Query::equal('category', ['none']), $aggregate()]);
                $this->assertCount(1, $empty, $method);
                $values = $empty[0];
                $this->assertNotSame([], $values, $method);
                foreach ($values as $name => $value) {
                    $this->assertStringStartsNotWith('$inputs:', (string) $name, $method);
                    $this->assertNull($value, $method.': '.$name);
                }

                $filled = $database->aggregate($collection, [Query::equal('category', ['a']), $aggregate(), $aggregate('named')]);
                $this->assertCount(1, $filled, $method);
                $values = $filled[0];
                $named = $values['named'] ?? null;
                unset($values['named']);
                $this->assertNotNull($named, $method);
                $this->assertCount(1, $values, $method);
                $this->assertEquals($named, \array_values($values)[0], $method.': the unaliased value is the aliased one');
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testProfiledReadsLogTheirValuesCollectionAndOperation(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\RawQuery::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'profiled_reads';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'category', size: 16)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        try {
            $database->createDocument($collection, new Document([
                '$id' => 'p1',
                '$permissions' => [Permission::read(Role::any())],
                'category' => 'profiled_value',
            ]));

            $profiler = $database->setProfiling(true)->getProfiler();
            $this->assertNotNull($profiler);

            try {
                $profiler->reset();
                $database->find($collection, [Query::equal('category', ['profiled_value'])]);
                $database->count($collection, [Query::equal('category', ['profiled_value'])]);
            } finally {
                $database->setProfiling(false);
            }

            $operations = [];
            foreach ($profiler->getLogs() as $log) {
                if ($log->collection !== $collection) {
                    continue;
                }
                $this->assertContains('profiled_value', $log->bindings, $log->query);
                $operations[] = $log->operation;
            }

            $this->assertSame(['document_find', 'document_count'], $operations);
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testSumResolvesABareNameOnlyAJoinDeclares(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $orders = 'sum_join_orders';
        $items = 'sum_join_items';
        $extras = 'sum_join_extras';
        $permissions = [Permission::create(Role::any()), Permission::read(Role::any())];
        $database->createCollection(Collection::create(
            id: $orders,
            attributes: [Attribute::string(key: 'item', size: 16), Attribute::integer(key: 'quantity')],
            permissions: $permissions,
        ));
        $database->createCollection(Collection::create(
            id: $items,
            attributes: [Attribute::string(key: 'code', size: 16), Attribute::integer(key: 'price'), Attribute::integer(key: 'quantity')],
            permissions: $permissions,
        ));
        $database->createCollection(Collection::create(
            id: $extras,
            attributes: [Attribute::string(key: 'code', size: 16), Attribute::integer(key: 'price')],
            permissions: $permissions,
        ));

        try {
            foreach ([['o1', 'a', 1], ['o2', 'b', 2], ['o3', 'a', 3]] as [$id, $item, $quantity]) {
                $database->createDocument($orders, new Document(['$id' => $id, '$permissions' => [], 'item' => $item, 'quantity' => $quantity]));
            }
            foreach ([['a', 10], ['b', 20]] as [$code, $price]) {
                $database->createDocument($items, new Document(['$id' => $code, '$permissions' => [], 'code' => $code, 'price' => $price, 'quantity' => 100]));
            }
            $database->createDocument($extras, new Document(['$id' => 'a', '$permissions' => [], 'code' => 'a', 'price' => 100]));

            $item = Query::join($items, 'it', [Query::on('item', 'code')]);
            $extra = Query::join($extras, 'ex', [Query::on('item', 'code')]);

            $this->assertEquals(40, $database->sum($orders, 'price', [$item]));
            $this->assertEquals(40, $database->sum($orders, 'it.price', [$item]));
            $this->assertEquals(20, $database->sum($orders, 'price', [$item, Query::equal('it.code', ['a'])]));
            $this->assertEquals(6, $database->sum($orders, 'quantity', [$item]), 'the main collection declares quantity');
            $this->assertEquals(200, $database->sum($orders, 'ex.price', [$item, $extra]));

            try {
                $database->sum($orders, 'price', [$item, $extra]);
                $this->fail('a name two joins declare was summed');
            } catch (QueryException $error) {
                $this->assertSame('Invalid query: Attribute "price" is ambiguous across joins; qualify it with a join alias', $error->getMessage());
            }

            try {
                $database->sum($orders, 'weight', [$item]);
                $this->fail('a name no collection declares was summed');
            } catch (QueryException $error) {
                $this->assertSame('Invalid query: Attribute not found in schema: weight', $error->getMessage());
            }
        } finally {
            foreach ([$orders, $items, $extras] as $collection) {
                $database->deleteCollection($collection);
            }
        }
    }

    public function testJoinedGroupSharingAMainGroupNameKeepsItsQualifiedName(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $orders = 'group_name_orders';
        $items = 'group_name_items';
        $permissions = [Permission::create(Role::any()), Permission::read(Role::any())];
        $database->createCollection(Collection::create(
            id: $orders,
            attributes: [Attribute::string(key: 'item', size: 16), Attribute::string(key: 'name', size: 16)],
            permissions: $permissions,
        ));
        $database->createCollection(Collection::create(
            id: $items,
            attributes: [Attribute::string(key: 'code', size: 16), Attribute::string(key: 'name', size: 16)],
            permissions: $permissions,
        ));

        try {
            foreach ([['o1', 'a', 'x'], ['o2', 'b', 'y'], ['o3', 'a', 'x']] as [$id, $item, $name]) {
                $database->createDocument($orders, new Document(['$id' => $id, '$permissions' => [], 'item' => $item, 'name' => $name]));
            }
            foreach ([['a', 'apple'], ['b', 'banana']] as [$code, $name]) {
                $database->createDocument($items, new Document(['$id' => $code, '$permissions' => [], 'code' => $code, 'name' => $name]));
            }

            foreach (['join' => Query::join($items, 'it', [Query::on('item', 'code')]), 'full outer join' => Query::fullOuterJoin($items, 'it', [Query::on('item', 'code')])] as $case => $join) {
                $this->assertEquals(
                    [['orders' => 2, 'name' => 'x', 'it.name' => 'apple'], ['orders' => 1, 'name' => 'y', 'it.name' => 'banana']],
                    $database->aggregate($orders, [$join, Query::count('*', 'orders'), Query::groupBy(['name', 'it.name']), Query::orderAsc('name')]),
                    $case,
                );
                $this->assertEquals(
                    [['orders' => 1, 'name' => 'y', 'it.name' => 'banana']],
                    $database->aggregate($orders, [$join, Query::count('*', 'orders'), Query::groupBy(['it.name', 'name']), Query::having([Query::equal('it.name', ['banana'])])]),
                    $case.': a having on the qualified group',
                );
                $this->assertEquals(
                    [['orders' => 2, 'it.name' => 'apple'], ['orders' => 1, 'it.name' => 'banana']],
                    $database->aggregate($orders, [$join, Query::count('*', 'orders'), Query::groupBy(['it.name']), Query::orderAsc('it.name')]),
                    $case.': a joined group alone keeps its qualified name',
                );
            }
        } finally {
            foreach ([$orders, $items] as $collection) {
                $database->deleteCollection($collection);
            }
        }
    }

    public function testJoinWildcardSelectAndBareJoinedOrder(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $orders = 'joined_shape_orders';
        $items = 'joined_shape_items';
        $extras = 'joined_shape_extras';
        $permissions = [Permission::create(Role::any()), Permission::read(Role::any())];
        $database->createCollection(Collection::create(
            id: $orders,
            attributes: [Attribute::string(key: 'item', size: 16), Attribute::integer(key: 'quantity'), Attribute::string(key: 'name', size: 16)],
            permissions: $permissions,
        ));
        $database->createCollection(Collection::create(
            id: $items,
            attributes: [Attribute::string(key: 'code', size: 16), Attribute::integer(key: 'price'), Attribute::string(key: 'name', size: 16)],
            permissions: $permissions,
        ));
        $database->createCollection(Collection::create(
            id: $extras,
            attributes: [Attribute::string(key: 'code', size: 16), Attribute::integer(key: 'price')],
            permissions: $permissions,
        ));

        try {
            foreach ([['o1', 'a', 1, 'x'], ['o2', 'b', 2, 'y'], ['o3', 'a', 3, 'x']] as [$id, $item, $quantity, $name]) {
                $database->createDocument($orders, new Document(['$id' => $id, '$permissions' => [], 'item' => $item, 'quantity' => $quantity, 'name' => $name]));
            }
            foreach ([['a', 10, 'apple'], ['b', 20, 'banana']] as [$code, $price, $name]) {
                $database->createDocument($items, new Document(['$id' => $code, '$permissions' => [], 'code' => $code, 'price' => $price, 'name' => $name]));
            }
            $database->createDocument($extras, new Document(['$id' => 'a', '$permissions' => [], 'code' => 'a', 'price' => 100]));

            $item = Query::join($items, 'it', [Query::on('item', 'code')]);
            $extra = Query::join($extras, 'ex', [Query::on('item', 'code')]);
            $ids = static function (array $documents): array {
                /** @var array<Document> $documents */
                return \array_map(static fn (Document $document): string => $document->getId(), $documents);
            };

            $rows = $database->find($orders, [$item, Query::select(['name', 'it.*']), Query::orderAsc('$id')]);
            $this->assertSame(['o1', 'o2', 'o3'], $ids($rows));
            $this->assertSame('y', $rows[1]->getAttribute('name'));
            $this->assertSame('banana', $rows[1]->getAttribute('it.name'));
            $this->assertEquals(20, $rows[1]->getAttribute('it.price'));
            $this->assertSame('b', $rows[1]->getAttribute('it.$id'));
            $this->assertNull($rows[1]->getAttribute('quantity'));

            $this->assertSame(['o2', 'o1', 'o3'], $ids($database->find($orders, [$item, Query::orderDesc('price'), Query::orderAsc('$id')])));
            $this->assertSame(['o2', 'o1', 'o3'], $ids($database->find($orders, [Query::fullOuterJoin($items, 'it', [Query::on('item', 'code')]), Query::orderDesc('price'), Query::orderAsc('$id')])));
            $this->assertSame(['o2', 'o1', 'o3'], $ids($database->find($orders, [$item, Query::orderDesc('name'), Query::orderAsc('$id')])), 'a name the main collection declares reads the main table');
            $this->assertEquals(
                [['orders' => 1, 'it.code' => 'b'], ['orders' => 2, 'it.code' => 'a']],
                $database->aggregate($orders, [$item, Query::count('*', 'orders'), Query::groupBy(['code']), Query::orderDesc('code')]),
            );

            foreach ([
                'Invalid query: Attribute "price" is ambiguous across joins; qualify it with a join alias' => fn (): array => $database->find($orders, [$item, $extra, Query::orderAsc('price')]),
                'Invalid query: Attribute not found in schema: weight' => fn (): array => $database->find($orders, [$item, Query::orderAsc('weight')]),
                'Invalid query: Cannot select "it.*": an aggregation query can only select the attributes it groups by' => fn (): array => $database->aggregate($orders, [$item, Query::count('*', 'orders'), Query::groupBy(['it.name']), Query::select(['it.*'])]),
                'Invalid query: Attribute not found in schema: zz' => fn (): array => $database->find($orders, [$item, Query::select(['name', 'zz.*'])]),
            ] as $message => $read) {
                try {
                    $read();
                    $this->fail('accepted: '.$message);
                } catch (QueryException $error) {
                    $this->assertSame($message, $error->getMessage());
                }
            }
        } finally {
            foreach ([$orders, $items, $extras] as $collection) {
                $database->deleteCollection($collection);
            }
        }
    }

    /**
     * Run $read with the profiler on; return its result and the statements it ran on $table.
     *
     * @template T
     *
     * @param  callable(): T  $read
     * @return array{T, list<string>}
     */
    private function statementsOn(Database $database, string $table, callable $read): array
    {
        $profiler = $database->setProfiling(true)->getProfiler();
        $this->assertNotNull($profiler);

        try {
            $profiler->reset();
            $result = $read();
        } finally {
            $database->setProfiling(false);
        }

        $statements = [];
        foreach ($profiler->getLogs() as $log) {
            if (\str_contains($log->query, $table) && ! \str_contains($log->query, '_metadata')) {
                $statements[] = $log->query;
            }
        }

        return [$result, $statements];
    }

    public function testIncreaseAndDecreaseFloorAMaximumAndCeilAMinimumOnAnInteger(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'fractional_bound_'.uniqid();

        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute($collection, Attribute::integer(key: 'count', required: true));
        $database->createDocument($collection, new Document(['$id' => 'counter', 'count' => 100]));

        try {
            $this->assertSame(101, $database->increaseDocumentAttribute($collection, 'counter', 'count', 1, 101.4)->getAttribute('count'));

            try {
                $database->increaseDocumentAttribute($collection, 'counter', 'count', 1, 101.4);
                $this->fail('An increase past a floored fractional maximum was accepted');
            } catch (LimitException $error) {
                $this->assertSame('Attribute value exceeds maximum limit: 101', $error->getMessage());
            }

            $this->assertSame(100, $database->decreaseDocumentAttribute($collection, 'counter', 'count', 1, 99.5)->getAttribute('count'));

            try {
                $database->decreaseDocumentAttribute($collection, 'counter', 'count', 1, 99.5);
                $this->fail('A decrease past a ceiled fractional minimum was accepted');
            } catch (LimitException $error) {
                $this->assertSame('Attribute value exceeds minimum limit: 100', $error->getMessage());
            }

            $this->assertSame(100, $database->getDocument($collection, 'counter')->getAttribute('count'));
            $this->assertSame(101, $database->increaseDocumentAttribute($collection, 'counter', 'count', 1, 102.0)->getAttribute('count'));
            $this->assertSame(100, $database->decreaseDocumentAttribute($collection, 'counter', 'count', 1, 99.0)->getAttribute('count'));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testIncreaseAndDecreaseKeepACounterWithinItsColumnRange(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = $this->createCounterRangeCollection($database);

        $refusals = [
            'an increase past the column maximum' => [fn () => $database->increaseDocumentAttribute($collection, 'row', 'b', 6), 'maximum limit: 10'],
            'an increase with a maximum above the column maximum' => [fn () => $database->increaseDocumentAttribute($collection, 'row', 'b', 6, 20), 'maximum limit: 10'],
            'an increase with a maximum below the column maximum' => [fn () => $database->increaseDocumentAttribute($collection, 'row', 'b', 4, 8), 'maximum limit: 8'],
            'a decrease past the column minimum' => [fn () => $database->decreaseDocumentAttribute($collection, 'row', 'b', 8), 'minimum limit: 0'],
            'a decrease with a minimum below the column minimum' => [fn () => $database->decreaseDocumentAttribute($collection, 'row', 'b', 8, -10), 'minimum limit: 0'],
            'a decrease with a minimum above the column minimum' => [fn () => $database->decreaseDocumentAttribute($collection, 'row', 'b', 4, 2), 'minimum limit: 2'],
            'an increase of a 64-bit integer past its column maximum' => [fn () => $database->increaseDocumentAttribute($collection, 'row', 'wide', 2), 'maximum limit: '.(PHP_INT_MAX - 1)],
            'a decrease of a 64-bit integer past its column minimum' => [fn () => $database->decreaseDocumentAttribute($collection, 'low', 'wide', 2), 'minimum limit: '.(PHP_INT_MIN + 1)],
            'an increase of a big integer past its column maximum' => [fn () => $database->increaseDocumentAttribute($collection, 'row', 'big', 2), 'maximum limit: '.(PHP_INT_MAX - 1)],
            'a decrease of a big integer past its column minimum' => [fn () => $database->decreaseDocumentAttribute($collection, 'low', 'big', 2), 'minimum limit: '.(PHP_INT_MIN + 1)],
            'an increase of a double past its column maximum' => [fn () => $database->increaseDocumentAttribute($collection, 'row', 'f', 0.75), 'maximum limit: 2.5'],
            'a decrease of a double past its column minimum' => [fn () => $database->decreaseDocumentAttribute($collection, 'row', 'f', 3.75), 'minimum limit: -1.5'],
        ];
        foreach ($refusals as $name => [$change, $message]) {
            try {
                $change();
                $this->fail($name.' was accepted');
            } catch (LimitException $error) {
                $this->assertSame('Attribute value exceeds '.$message, $error->getMessage(), $name);
            }
        }

        $stored = $database->getDocument($collection, 'row');
        $this->assertSame(5, $stored->getAttribute('b'));
        $this->assertSame(PHP_INT_MAX - 2, $stored->getAttribute('wide'));
        $this->assertSame(PHP_INT_MAX - 2, $this->storedNumber($stored->getAttribute('big')));
        $this->assertSame(2.0, $stored->getAttribute('f'));
        $low = $database->getDocument($collection, 'low');
        $this->assertSame(PHP_INT_MIN + 2, $low->getAttribute('wide'));
        $this->assertSame(PHP_INT_MIN + 2, $this->storedNumber($low->getAttribute('big')));

        $this->assertSame(10, $database->increaseDocumentAttribute($collection, 'row', 'b', 5)->getAttribute('b'));
        $this->assertSame(0, $database->decreaseDocumentAttribute($collection, 'row', 'b', 10, -5)->getAttribute('b'));
        $this->assertSame(PHP_INT_MAX - 1, $database->increaseDocumentAttribute($collection, 'row', 'wide', 1)->getAttribute('wide'));
        $this->assertSame(PHP_INT_MAX - 1, $this->storedNumber($database->increaseDocumentAttribute($collection, 'row', 'big', 1)->getAttribute('big')));
        $this->assertSame(PHP_INT_MIN + 1, $database->decreaseDocumentAttribute($collection, 'low', 'wide', 1)->getAttribute('wide'));
        $this->assertSame(PHP_INT_MIN + 1, $this->storedNumber($database->decreaseDocumentAttribute($collection, 'low', 'big', 1)->getAttribute('big')));
        $this->assertSame(2.5, $database->increaseDocumentAttribute($collection, 'row', 'f', 0.5, 100)->getAttribute('f'));
        $this->assertSame(-1.5, $database->decreaseDocumentAttribute($collection, 'row', 'f', 4.0)->getAttribute('f'));

        $stored = $database->getDocument($collection, 'row');
        $this->assertSame(0, $stored->getAttribute('b'));
        $this->assertSame(PHP_INT_MAX - 1, $stored->getAttribute('wide'));
        $this->assertSame(PHP_INT_MAX - 1, $this->storedNumber($stored->getAttribute('big')));
        $this->assertSame(-1.5, $stored->getAttribute('f'));
        $low = $database->getDocument($collection, 'low');
        $this->assertSame(PHP_INT_MIN + 1, $low->getAttribute('wide'));
        $this->assertSame(PHP_INT_MIN + 1, $this->storedNumber($low->getAttribute('big')));
    }

    public function testAnIncreaseTheStoredValueAlreadyPassedTheBoundOfChangesNothing(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = $this->createCounterRangeCollection($database);
        $definition = $database->getCollection($collection);
        $adapter = $database->getAdapter();
        $stored = static fn (string $attribute): mixed => $adapter->getDocument($definition, 'row')->getAttribute($attribute);

        $database->updateDocument($collection, 'row', new Document(['b' => 9]));
        $now = DateTime::now();

        $this->assertTrue($adapter->increaseDocumentAttribute($definition, 'row', 'b', 1, $now, max: 9), 'the first of two increases read at 9 reaches the maximum');
        $this->assertFalse($adapter->increaseDocumentAttribute($definition, 'row', 'b', 1, $now, max: 9), 'the second of two increases read at 9 passes the maximum');
        $this->assertSame(10, $this->storedNumber($stored('b')));

        $this->assertTrue($adapter->increaseDocumentAttribute($definition, 'row', 'b', -10, $now, min: 10));
        $this->assertFalse($adapter->increaseDocumentAttribute($definition, 'row', 'b', -10, $now, min: 10));
        $this->assertSame(0, $this->storedNumber($stored('b')));

        $this->assertFalse($adapter->increaseDocumentAttribute($definition, 'row', 'f', 1.0, $now, max: 1.5));
        $this->assertFalse($adapter->increaseDocumentAttribute($definition, 'row', 'f', -4.0, $now, min: 2.5));
        $this->assertSame(2.0, (float) $this->storedNumber($stored('f')));
    }

    /**
     * A number as an adapter or a big integer attribute hands it back: an integer string as its integer.
     */
    private function storedNumber(mixed $value): int|float
    {
        if (! \is_numeric($value)) {
            $this->fail('Expected a stored number, got '.\get_debug_type($value));
        }

        return $value + 0;
    }

    private function createCounterRangeCollection(Database $database): string
    {
        Structure::addFormat(self::COUNTER_INTEGER_RANGE, static fn (array $attribute): Range => self::counterRange($attribute, Range::TYPE_INTEGER), ColumnType::Integer);
        Structure::addFormat(self::COUNTER_BIG_INTEGER_RANGE, static fn (array $attribute): Range => self::counterRange($attribute, Range::TYPE_INTEGER), ColumnType::BigInteger);
        Structure::addFormat(self::COUNTER_DOUBLE_RANGE, static fn (array $attribute): Range => self::counterRange($attribute, Range::TYPE_FLOAT), ColumnType::Double);

        $collection = 'counter_range_'.uniqid();
        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute($collection, Attribute::integer(key: 'b', format: new Format(self::COUNTER_INTEGER_RANGE, ['min' => 0, 'max' => 10])));
        $database->createAttribute($collection, Attribute::integer(key: 'wide', width: IntegerWidth::Bits64, format: new Format(self::COUNTER_INTEGER_RANGE, ['min' => PHP_INT_MIN + 1, 'max' => PHP_INT_MAX - 1])));
        $database->createAttribute($collection, Attribute::bigInteger(key: 'big', format: new Format(self::COUNTER_BIG_INTEGER_RANGE, ['min' => PHP_INT_MIN + 1, 'max' => PHP_INT_MAX - 1])));
        $database->createAttribute($collection, Attribute::double(key: 'f', format: new Format(self::COUNTER_DOUBLE_RANGE, ['min' => -1.5, 'max' => 2.5])));
        $database->createDocument($collection, new Document(['$id' => 'row', 'b' => 5, 'wide' => PHP_INT_MAX - 2, 'big' => PHP_INT_MAX - 2, 'f' => 2.0]));
        $database->createDocument($collection, new Document(['$id' => 'low', 'b' => 0, 'wide' => PHP_INT_MIN + 2, 'big' => PHP_INT_MIN + 2, 'f' => 0.0]));

        return $collection;
    }

    /**
     * The range Appwrite's intRange, bigintRange and floatRange formats hold a column to.
     *
     * @param  array<string, mixed>  $attribute
     */
    private static function counterRange(array $attribute, string $type): Range
    {
        /** @var array{min?: int|float, max?: int|float} $options */
        $options = $attribute['formatOptions'] ?? [];

        return new Range($options['min'] ?? -INF, $options['max'] ?? INF, $type);
    }

    public function testIncreaseAndDecreaseRoundTheChangeValueOnAnInteger(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = 'fractional_change_'.uniqid();

        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));
        $database->createAttribute($collection, Attribute::integer(key: 'count', required: true));
        $database->createDocument($collection, new Document(['$id' => 'counter', 'count' => 100]));

        try {
            $this->assertSame(102, $database->increaseDocumentAttribute($collection, 'counter', 'count', 1.5)->getAttribute('count'));
            $this->assertSame(101, $database->decreaseDocumentAttribute($collection, 'counter', 'count', 0.5)->getAttribute('count'));
            $this->assertSame(101, $database->decreaseDocumentAttribute($collection, 'counter', 'count', 0.4)->getAttribute('count'));
            $this->assertSame(101, $database->getDocument($collection, 'counter')->getAttribute('count'));
            $this->assertSame(103, $database->increaseDocumentAttribute($collection, 'counter', 'count', 2)->getAttribute('count'));
        } finally {
            $database->deleteCollection($collection);
        }
    }

    /**
     * A distinct row carried `$id`, `$sequence`, `$createdAt` and `$updatedAt` as null whenever the read did not
     * select them, so `new Document($row->getArrayCopy())` refused it: "$id must be of type string". A distinct row
     * carries only what it selects, and every row a read returns rebuilds into an equal Document.
     */
    public function testDistinctRowsCarryOnlyWhatTheySelectAndRebuildIntoADocument(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = 'distinct_rows_'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'k', size: 32),
                Attribute::integer(key: 'n'),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $database->withPreserveDates(true, function () use ($database, $collection): void {
            foreach ([['a', 1], ['a', 1], ['b', 2], [null, null]] as $second => [$k, $n]) {
                $database->createDocument($collection, new Document([
                    'k' => $k,
                    'n' => $n,
                    '$createdAt' => '2026-01-01T00:00:0'.$second.'.000+00:00',
                    '$permissions' => [Permission::read(Role::any())],
                ]));
            }
        });

        $roundTrip = function (array $rows, string $case): void {
            foreach ($rows as $row) {
                $this->assertInstanceOf(Document::class, $row);
                $this->assertEquals($row->getArrayCopy(), (new Document($row->getArrayCopy()))->getArrayCopy(), $case);
            }
        };

        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            try {
                $database->find($collection, [Query::distinct(), Query::select(['k'])]);
                $this->fail('A distinct() read is refused where the adapter cannot deduplicate rows');
            } catch (QueryException) {
                $this->addToAssertionCount(1);
            }

            $roundTrip($database->find($collection, [Query::select(['k'])]), 'a read of selected attributes');
            $database->deleteCollection($collection);

            return;
        }

        $values = $database->find($collection, [Query::distinct(), Query::select(['k'])]);
        $roundTrip($values, 'distinct without $id');
        $copies = \array_map(static fn (Document $row): array => $row->getArrayCopy(), $values);
        \usort($copies, static fn (array $a, array $b): int => [$a['k'] !== null, $a['k']] <=> [$b['k'] !== null, $b['k']]);
        $this->assertSame(
            [['k' => null, '$collection' => $collection], ['k' => 'a', '$collection' => $collection], ['k' => 'b', '$collection' => $collection]],
            $copies,
        );

        $pairs = $database->find($collection, [Query::distinct(), Query::select(['k', 'n']), Query::orderAsc('k'), Query::orderAsc('n')]);
        $this->assertCount(3, $pairs);
        foreach ($pairs as $row) {
            $this->assertFalse($row->offsetExists('$id'));
            $this->assertFalse($row->offsetExists('$sequence'));
        }
        $roundTrip($pairs, 'distinct of two attributes');

        $stamped = $database->find($collection, [Query::distinct(), Query::select(['k', '$createdAt'])]);
        $this->assertCount(4, $stamped);
        foreach ($stamped as $row) {
            $this->assertFalse($row->offsetExists('$id'));
            $this->assertIsString($row->getAttribute('$createdAt'));
        }
        $roundTrip($stamped, 'distinct of an internal attribute but $id');

        $identified = $database->find($collection, [Query::distinct(), Query::select(['k', '$id'])]);
        $this->assertCount(4, $identified);
        foreach ($identified as $row) {
            $this->assertIsString($row->getAttribute('$id'));
            $this->assertNotSame('', $row->getAttribute('$id'));
        }
        $roundTrip($identified, 'distinct with $id');

        $paged = [Query::distinct(), Query::select(['k']), Query::isNotNull('k'), Query::orderAsc('k'), Query::limit(1)];
        $first = $database->find($collection, $paged);
        $next = $database->find($collection, [...$paged, Query::cursorAfter($first[0])]);
        $this->assertSame(['a'], \array_map(static fn (Document $row): mixed => $row->getAttribute('k'), $first));
        $this->assertSame(['b'], \array_map(static fn (Document $row): mixed => $row->getAttribute('k'), $next));
        $roundTrip([...$first, ...$next], 'distinct pages');

        $documents = $database->find($collection, [Query::select(['k'])]);
        $this->assertCount(4, $documents);
        foreach ($documents as $document) {
            $this->assertIsString($document->getAttribute('$id'));
        }
        $roundTrip($documents, 'a read of selected attributes');

        $database->deleteCollection($collection);
    }

    public function testDistinctIsRefusedWhereTheAdapterCannotDeduplicate(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = 'distinct_capability';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'colour', size: 32, required: false)],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
            ],
            documentSecurity: false,
        ));

        try {
            foreach (['first', 'second'] as $id) {
                $database->createDocument($collection, new Document(['$id' => $id, 'colour' => 'red']));
            }

            $read = fn (): array => $database->skipValidation(fn (): array => $database->find($collection, [
                Query::select(['colour']),
                Query::distinct(),
            ]));

            if ($database->getAdapter()->supports(Capability::Aggregations)) {
                $this->assertSame(['red'], \array_map(fn (Document $row): mixed => $row->getAttribute('colour'), $read()));

                return;
            }

            try {
                $read();
                $this->fail('A distinct() read must be refused where the adapter cannot deduplicate rows');
            } catch (QueryException $exception) {
                $this->assertSame('Distinct queries are not supported by this adapter', $exception->getMessage());
            }
        } finally {
            $database->deleteCollection($collection);
        }
    }

    public function testNestedPathOnAPlainAttributeIsAnInvalidQuery(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'nestedPathPlain';
        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::read(Role::any()), Permission::create(Role::any())]));

        try {
            $database->createAttribute($collection, Attribute::string(key: 'name', size: 64, required: true));
            $database->createDocument($collection, new Document(['name' => 'a', '$permissions' => [Permission::read(Role::any())]]));

            $reads = [
                'filter' => fn (): array => $database->find($collection, [Query::equal('name.x', ['a'])]),
                'count' => fn (): int => $database->count($collection, [Query::equal('name.x', ['a'])]),
                'select' => fn (): array => $database->find($collection, [Query::select(['name.x'])]),
            ];

            foreach ($reads as $shape => $read) {
                try {
                    $read();
                    $this->fail("A {$shape} on a nested path under a plain attribute must be refused");
                } catch (QueryException $e) {
                    $this->assertStringContainsString('nested attribute on: name', $e->getMessage(), $shape);
                }
            }

            $this->assertCount(1, $database->find($collection, [Query::equal('name', ['a'])]));
        } finally {
            $database->deleteCollection($collection);
        }
    }
}
