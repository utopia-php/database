<?php

namespace Tests\Unit;

use Closure;
use MongoDB\BSON\Int64;
use MongoDB\BSON\UTCDateTime;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\TestCase;
use stdClass;
use Throwable;
use Utopia\Database\Adapter\Mongo;
use Utopia\Database\Attribute;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Timeout as TimeoutException;
use Utopia\Database\Exception\Type as TypeException;
use Utopia\Database\Index;
use Utopia\Database\Operator;
use Utopia\Database\OperatorType;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipSide;
use Utopia\Database\Storage;
use Utopia\Database\Validator\Authorization;
use Utopia\Mongo\Client;
use Utopia\Mongo\Exception as MongoException;
use Utopia\Query\Schema\ColumnType;

final class MongoAdapterPathsTest extends TestCase
{
    private const string NAMESPACE = 'paths';

    private const string BOOKS = self::NAMESPACE.'_books';

    /**
     * @var list<array{0: string, 1: list<mixed>}>
     */
    private array $calls = [];

    /**
     * @var array<string, Closure(list<mixed>): mixed>
     */
    private array $replies = [];

    public function testManyToManyKeysAreRenamedInTheJunctionOfEitherSide(): void
    {
        $this->replies['find'] = fn (array $arguments): stdClass => self::batch(match (self::filterOf($arguments)[Storage::UID] ?? null) {
            'books' => [(object) [Storage::UID => 'books', Storage::SEQUENCE => '11']],
            'authors' => [(object) [Storage::UID => 'authors', Storage::SEQUENCE => '22']],
            default => [],
        });
        $adapter = $this->adapter();

        $adapter->updateRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'authors', twoWayKey: 'books'), RelationshipSide::Parent, new Update(key: 'writers'));
        $adapter->updateRelationship('authors', Relationship::manyToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'authors'), RelationshipSide::Child, new Update(key: 'titles'));

        $this->assertSame([
            [self::NAMESPACE.'__11_22', ['$rename' => ['authors' => 'writers']]],
            [self::NAMESPACE.'__11_22', ['$rename' => ['books' => 'titles']]],
        ], \array_map(static fn (array $arguments): array => [$arguments[0] ?? null, $arguments[2] ?? null], $this->argumentsOf('update')));
    }

    public function testFulltextIndexesAreCreatedWithoutTheCollation(): void
    {
        $adapter = $this->adapter();

        $adapter->createIndex('books', Index::fulltext(key: 'by_text', attributes: ['title']), [], ['locale' => 'en']);
        $adapter->createIndex('books', Index::key(key: 'by_title', attributes: ['title']), [], ['locale' => 'en']);

        $specifications = \array_map(static fn (array $arguments): mixed => \is_array($arguments[1] ?? null) ? ($arguments[1][0] ?? null) : null, $this->argumentsOf('createIndexes'));
        $this->assertCount(2, $specifications);
        $this->assertIsArray($specifications[0]);
        $this->assertArrayNotHasKey('collation', $specifications[0]);
        $this->assertIsArray($specifications[1]);
        $this->assertSame(['locale' => 'en', 'strength' => 1], $specifications[1]['collation'] ?? null);
    }

    public function testUniqueIndexCreationWaitsUntilTheBuildIsReady(): void
    {
        $listings = 0;
        $this->replies['query'] = function (array $arguments) use (&$listings): stdClass {
            $listings++;

            return (object) ['cursor' => (object) ['firstBatch' => [
                (object) ['name' => 'unique_title', 'buildState' => $listings === 1 ? 'building' : 'ready'],
            ]]];
        };

        $this->assertTrue($this->adapter()->createIndex('books', Index::unique(key: 'unique_title', attributes: ['title'])));
        $this->assertSame(2, $listings, 'The index list must be read again while the build is not ready');
    }

    public function testIndexCreationFailuresAreMapped(): void
    {
        $this->replies['createIndexes'] = static fn (): never => throw new MongoException('Index already exists with a different name', 85);

        $this->expectException(DuplicateException::class);
        $this->expectExceptionMessage('Index already exists');
        $this->adapter()->createIndex('books', Index::key(key: 'by_title', attributes: ['title']));
    }

    public function testRenamingAnIndexTheMetadataDoesNotListIsRefused(): void
    {
        $this->replies['find'] = static fn (): stdClass => self::batch([(object) [
            Storage::UID => 'books',
            'indexes' => \json_encode([['$id' => 'by_title', 'key' => 'by_title', 'type' => 'key', 'attributes' => ['title']]]),
            'attributes' => '[]',
        ]]);

        try {
            $this->adapter()->renameIndex('books', 'missing', 'renamed');
            $this->fail('Renaming an index the metadata does not list must be refused');
        } catch (DatabaseException $exception) {
            $this->assertSame('Index not found: missing', $exception->getMessage());
        }

        $this->assertSame([], $this->argumentsOf('dropIndexes'));
        $this->assertSame([], $this->argumentsOf('createIndexes'));
    }

    public function testRenamingAnIndexTheSchemaDoesNotHaveFailsWithTheDriverError(): void
    {
        $this->replyWithIndexMetadata();
        $this->replies['dropIndexes'] = static fn (): never => throw new MongoException('index not found with name [by_title]', 27);

        try {
            $this->adapter()->renameIndex('books', 'by_title', 'by_name');
            $this->fail('Renaming an index the schema does not have must fail');
        } catch (MongoException $exception) {
            $this->assertSame(27, $exception->getCode());
        }

        $this->assertSame([], $this->argumentsOf('createIndexes'));
    }

    public function testRenamingAnIndexTheSchemaHasRebuildsItUnderTheNewName(): void
    {
        $this->replyWithIndexMetadata();

        $this->assertTrue($this->adapter()->renameIndex('books', 'by_title', 'by_name'));
        $this->assertSame([[self::NAMESPACE.'_books', ['by_title'], []]], $this->argumentsOf('dropIndexes'));
        $this->assertSame(['by_name'], \array_map(static function (array $arguments): mixed {
            $indexes = $arguments[1] ?? null;
            $first = \is_array($indexes) ? ($indexes[0] ?? null) : null;

            return \is_array($first) ? ($first['name'] ?? null) : null;
        }, $this->argumentsOf('createIndexes')));
    }

    public function testSharedIndexesAreTheKeysListedByDefinitionsTheOwnerDoesNotOwnAcrossBatches(): void
    {
        $this->replies['find'] = static fn (): stdClass => (object) ['cursor' => (object) [
            'firstBatch' => [(object) ['indexes' => \json_encode([['$id' => 'By_Title'], ['$id' => 'unique_isbn']])]],
            'id' => 7,
        ]];
        $this->replies['getMore'] = static fn (): stdClass => (object) ['cursor' => (object) [
            'nextBatch' => [(object) ['indexes' => \json_encode([['$id' => 'by_year']])], (object) []],
            'id' => 0,
        ]];
        $adapter = $this->adapter();

        $this->assertSame([], $adapter->getSharedIndexes('books', 1), 'Without shared tables no other tenant shares an index');
        $this->assertSame([], $this->argumentsOf('find'));

        $adapter->setSharedTables(true)->setTenant(1);

        $this->assertSame(['by_title', 'unique_isbn', 'by_year'], $adapter->getSharedIndexes('books', 2));
        $this->assertSame([[self::NAMESPACE.'__metadata', [Storage::UID => 'books', Storage::TENANT => ['$ne' => 2]]]], \array_map(
            static fn (array $arguments): array => [$arguments[0] ?? null, $arguments[1] ?? null],
            $this->argumentsOf('find'),
        ));
        $this->assertSame([7], \array_map(static fn (array $arguments): mixed => $arguments[0] ?? null, $this->argumentsOf('getMore')));
    }

    public function testANonNumericPowerExponentIsRefused(): void
    {
        try {
            $this->adapter()->updateDocument(new Document(['$id' => 'books']), 'first', new Document(['price' => Operator::power('two')]), true);
            $this->fail('A non-numeric power exponent must be refused');
        } catch (DatabaseException $exception) {
            $this->assertSame('Invalid numeric operand for operator power', $exception->getMessage());
        }

        $this->assertSame([], $this->argumentsOf('query'), 'No update may reach the server');
    }

    public function testSequencesAreReadBeyondTheFirstBatch(): void
    {
        $this->replies['find'] = static fn (): stdClass => (object) ['cursor' => (object) [
            'firstBatch' => [(object) [Storage::UID => 'first', Storage::SEQUENCE => 'one']],
            'id' => 7,
        ]];
        $this->replies['getMore'] = static fn (): stdClass => (object) ['cursor' => (object) [
            'nextBatch' => [(object) [Storage::UID => 'second', Storage::SEQUENCE => 'two']],
            'id' => 0,
        ]];

        $documents = $this->adapter()->getSequences(new Document(['$id' => 'books']), [new Document(['$id' => 'first']), new Document(['$id' => 'second'])]);

        $this->assertSame(['one', 'two'], \array_map(static fn (Document $document): ?string => $document->getSequence(), $documents));
        $this->assertSame([7], \array_map(static fn (array $arguments): mixed => $arguments[0] ?? null, $this->argumentsOf('getMore')));
    }

    public function testSequenceReadFailuresAreMapped(): void
    {
        $this->replies['find'] = static fn (): never => throw new MongoException('operation exceeded time limit', 50);

        $this->expectException(TimeoutException::class);
        $this->adapter()->getSequences(new Document(['$id' => 'books']), [new Document(['$id' => 'first'])]);
    }

    public function testIntegerOperatorOperandsAreCastBeforeTheWrite(): void
    {
        $adapter = $this->adapter();
        $collection = new Document(['attributes' => [['$id' => 'count', 'type' => ColumnType::Integer->value, 'array' => false]]]);

        $document = $adapter->castBefore($collection, new Document(['count' => Operator::increment('5', '100')]));

        $operator = $document->getAttribute('count');
        $this->assertInstanceOf(Operator::class, $operator);
        $this->assertSame([5, 100], $operator->getValues());

        $this->expectException(TypeException::class);
        $this->expectExceptionMessage('outside the signed 64-bit range');
        $adapter->castBefore($collection, new Document(['count' => Operator::increment('9223372036854775808')]));
    }

    public function testArrayAttributesAreDecodedOrWrappedBeforeTheWrite(): void
    {
        $collection = new Document(['attributes' => [
            ['$id' => 'tags', 'type' => ColumnType::String->value, 'array' => true],
            ['$id' => 'labels', 'type' => ColumnType::String->value, 'array' => true],
            ['$id' => 'meta', 'type' => ColumnType::Object->value, 'array' => false],
        ]]);

        $adapter = $this->adapter();
        $document = $adapter->castBefore($collection, new Document([
            'tags' => '["a","b"]',
            'labels' => 7,
            'meta' => '{"colour":"red"}',
        ]));

        $this->assertSame(['a', 'b'], $document->getAttribute('tags'));
        $this->assertSame([7], $document->getAttribute('labels'));
        $this->assertEquals((object) ['colour' => 'red'], $document->getAttribute('meta'));

        $this->expectException(DatabaseException::class);
        $this->expectExceptionMessage('Failed to decode JSON for attribute tags');
        $adapter->castBefore($collection, new Document(['tags' => 'not json']));
    }

    public function testStoredValuesAreReadBackByTheirAttributeType(): void
    {
        $adapter = $this->adapter();
        $collection = new Document(['attributes' => [
            ['$id' => 'tags', 'type' => ColumnType::String->value, 'array' => true],
            ['$id' => 'labels', 'type' => ColumnType::String->value, 'array' => true],
            ['$id' => 'count', 'type' => ColumnType::Integer->value, 'array' => false],
        ]]);

        $empty = new Document();
        $this->assertSame($empty, $adapter->castAfter($collection, [$empty])[0]);

        $document = $adapter->castAfter($collection, [new Document([
            'tags' => '["a","b"]',
            'labels' => 7,
            'count' => '42',
        ])])[0];

        $this->assertSame(['a', 'b'], $document->getAttribute('tags'));
        $this->assertSame(['7'], $document->getAttribute('labels'));
        $this->assertSame(42, $document->getAttribute('count'));

        $this->expectException(DatabaseException::class);
        $this->expectExceptionMessage('Failed to decode JSON for attribute tags');
        $adapter->castAfter($collection, [new Document(['tags' => 'not json'])]);
    }

    public function testSchemalessCastingKeepsStringsThatAreNotDates(): void
    {
        $adapter = $this->adapter();
        $adapter->setSchemaless(true);
        $collection = new Document(['indexes' => [['$id' => 'expiry', 'type' => 'ttl', 'attributes' => ['expiresAt']]]]);

        $document = $adapter->castBefore($collection, new Document([
            'expiresAt' => '2026-13-45T99:99:99Z',
            'label' => 'plain',
        ]));

        $this->assertSame('2026-13-45T99:99:99Z', $document->getAttribute('expiresAt'));
        $this->assertSame('plain', $document->getAttribute('label'));
    }

    #[RequiresPhpExtension('mongodb')]
    public function testNumericDatesAndInt64ValuesAreConverted(): void
    {
        $adapter = $this->adapter();

        $before = $adapter->castBefore(
            new Document(['attributes' => [['$id' => 'when', 'type' => ColumnType::Datetime->value, 'array' => false]]]),
            new Document(['when' => '1700000000000']),
        );
        $when = $before->getAttribute('when');
        $this->assertInstanceOf(UTCDateTime::class, $when);
        $this->assertSame('1700000000000', (string) $when);

        $after = $adapter->castAfter(
            new Document(['attributes' => [['$id' => 'count', 'type' => ColumnType::BigInteger->value, 'array' => false]]]),
            [new Document(['count' => new Int64('9007199254740993')])],
        )[0];
        $this->assertSame(9007199254740993, $after->getAttribute('count'));
    }

    public function testReconnectReconnectsTheClient(): void
    {
        $adapter = $this->adapter();
        $connections = \count($this->argumentsOf('connect'));

        $adapter->reconnect();

        $this->assertCount($connections + 1, $this->argumentsOf('connect'));
    }

    public function testOperatorsRefuseOperandsOfTheWrongType(): void
    {
        $cases = [
            'dateAddDays' => [new Operator(OperatorType::DateAddDays, '', ['5']), 'Invalid integer operand for operator dateAddDays'],
            'arrayInsert' => [new Operator(OperatorType::ArrayInsert, '', ['1', 'x']), 'Invalid integer operand for operator arrayInsert'],
            'arrayFilter' => [new Operator(OperatorType::ArrayFilter, '', [5]), 'Invalid string operand for operator arrayFilter'],
        ];

        foreach ($cases as $case => [$operator, $message]) {
            try {
                $this->adapter()->updateDocument(new Document(['$id' => 'books']), 'first', new Document(['value' => $operator]), true);
                $this->fail("{$case}: an operand of the wrong type must be refused");
            } catch (DatabaseException $exception) {
                $this->assertSame($message, $exception->getMessage(), $case);
            }
        }

        $this->assertSame([], $this->argumentsOf('query'), 'No update may reach the server');
    }

    public function testAReadEndingOnAFullBatchKillsItsCursor(): void
    {
        $this->replies['find'] = static fn (): stdClass => (object) ['cursor' => (object) [
            'firstBatch' => \array_map(static fn (int $index): object => (object) [Storage::UID => 'row'.$index], \range(1, 3)),
            'id' => 7,
        ]];
        $this->replies['getMore'] = static fn (): stdClass => (object) ['cursor' => (object) ['nextBatch' => [], 'id' => 7]];

        $documents = $this->adapter()->find(new Document(['$id' => 'books']), limit: null);

        $this->assertCount(3, $documents);
        $this->assertSame([['killCursors' => self::NAMESPACE.'_books', 'cursors' => [7]]], \array_map(static fn (array $arguments): mixed => $arguments[0] ?? null, $this->argumentsOf('query')));
    }

    public function testResponsesWithoutACursorIdEndTheRead(): void
    {
        $this->replies['find'] = static fn (): stdClass => (object) ['cursor' => (object) ['firstBatch' => [(object) [Storage::UID => 'first']]]];

        $this->assertCount(1, $this->adapter()->find(new Document(['$id' => 'books']), limit: null));
        $this->assertSame([], $this->argumentsOf('getMore'));

        $this->calls = [];
        $this->replies['find'] = static fn (): stdClass => (object) ['cursor' => (object) ['firstBatch' => [(object) [Storage::UID => 'first']], 'id' => 7]];
        $this->replies['getMore'] = static fn (): stdClass => (object) ['cursor' => (object) ['nextBatch' => [(object) [Storage::UID => 'second']]]];

        $this->assertCount(2, $this->adapter()->find(new Document(['$id' => 'books']), limit: null));
        $this->assertCount(1, $this->argumentsOf('getMore'));
        $this->assertSame([], $this->argumentsOf('query'), 'A cursor the server closed must not be killed');
    }

    public function testDollarPrefixedUserKeyRoundTrips(): void
    {
        $this->replies['find'] = static fn (): stdClass => self::batch([(object) [Storage::UID => 'first', '_custom' => 'x']]);

        $created = $this->adapter()->createDocument(new Document(['$id' => 'books']), new Document(['$id' => 'first', '$permissions' => [], '$custom' => 'x']));

        $inserted = $this->argumentsOf('insert')[0][1] ?? null;
        $this->assertIsArray($inserted);
        $this->assertSame('x', $inserted['_custom'] ?? null);
        $this->assertArrayNotHasKey('$custom', $inserted);
        $this->assertSame('x', $created->getAttribute('$custom'));
    }

    /**
     * @return iterable<string, array{0: string, 1: Relationship, 2: Update, 3: list<Attribute>, 4: list<Index>, 5: list<list<mixed>>}>
     */
    public static function relationshipRenames(): iterable
    {
        $author = Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books');
        $writes = static fn (string $collection, array $rename, string $index, array $attributes): array => [
            ['update', self::NAMESPACE.'_'.$collection, ['$rename' => $rename]],
            ['dropIndexes', self::NAMESPACE.'_'.$collection, [$index]],
            ['createIndexes', self::NAMESPACE.'_'.$collection, [$index, $attributes, true]],
        ];

        yield 'key of this collection' => [
            'books',
            $author,
            new Update(key: 'writer'),
            [Attribute::string(key: 'title', size: 64), Attribute::relationship('author', $author, RelationshipSide::Parent)],
            [Index::key(key: '_index_author', attributes: ['author']), Index::key(key: 'by_title', attributes: ['title']), Index::unique(key: 'unique_author_title', attributes: ['author', 'title'])],
            $writes('books', ['author' => 'writer'], 'unique_author_title', ['writer', 'title']),
        ];

        yield 'key renamed back once the metadata names it again' => [
            'books',
            Relationship::manyToOne(relatedCollection: 'authors', key: 'writer', twoWayKey: 'books'),
            new Update(key: 'author'),
            [Attribute::string(key: 'title', size: 64), Attribute::relationship('author', $author, RelationshipSide::Parent)],
            [Index::key(key: '_index_author', attributes: ['author']), Index::key(key: 'by_title', attributes: ['title']), Index::unique(key: 'unique_author_title', attributes: ['author', 'title'])],
            $writes('books', ['writer' => 'author'], 'unique_author_title', ['author', 'title']),
        ];

        $books = Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'author');
        yield 'two-way key of the related collection' => [
            'authors',
            $books,
            new Update(twoWayKey: 'writer'),
            [Attribute::string(key: 'title', size: 64), Attribute::relationship('author', $books->inverse('authors'), RelationshipSide::Child)],
            [Index::key(key: '_index_author', attributes: ['author']), Index::unique(key: 'unique_author_title', attributes: ['author', 'title'])],
            $writes('books', ['author' => 'writer'], 'unique_author_title', ['writer', 'title']),
        ];

        $mentor = Relationship::oneToOne(relatedCollection: 'people', key: 'mentor', twoWay: true, twoWayKey: 'mentee');
        yield 'both keys of a self-relationship' => [
            'people',
            $mentor,
            new Update(key: 'guide', twoWayKey: 'pupil'),
            [Attribute::relationship('mentor', $mentor, RelationshipSide::Parent), Attribute::relationship('mentee', $mentor->inverse('people'), RelationshipSide::Child)],
            [Index::key(key: '_index_mentor', attributes: ['mentor']), Index::key(key: '_index_mentee', attributes: ['mentee']), Index::unique(key: 'unique_pair', attributes: ['mentor', 'mentee'])],
            $writes('people', ['mentor' => 'guide', 'mentee' => 'pupil'], 'unique_pair', ['guide', 'pupil']),
        ];

        yield 'dotted object path beside the renamed key' => [
            'books',
            $author,
            new Update(key: 'writer'),
            [Attribute::object('meta'), Attribute::relationship('author', $author, RelationshipSide::Parent)],
            [Index::key(key: '_index_author', attributes: ['author']), Index::unique(key: 'unique_author_colour', attributes: ['author', 'meta.colour'])],
            $writes('books', ['author' => 'writer'], 'unique_author_colour', ['writer', 'meta.colour']),
        ];

        yield 'user index whose key has the relationship prefix' => [
            'books',
            $author,
            new Update(key: 'writer'),
            [Attribute::string(key: 'title', size: 64), Attribute::relationship('author', $author, RelationshipSide::Parent)],
            [Index::key(key: '_index_author', attributes: ['author']), Index::unique(key: '_index_custom', attributes: ['author', 'title'])],
            $writes('books', ['author' => 'writer'], '_index_custom', ['writer', 'title']),
        ];
    }

    /**
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     * @param  list<list<mixed>>  $expected
     */
    #[DataProvider('relationshipRenames')]
    public function testRenamingARelationshipKeyRebuildsTheUserIndexesOnTheNewField(string $collection, Relationship $relationship, Update $update, array $attributes, array $indexes, array $expected): void
    {
        $this->replies['find'] = static fn (): stdClass => self::batch([(object) [
            Storage::UID => $collection,
            'indexes' => \json_encode(\array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $indexes)),
            'attributes' => \json_encode(\array_map(static fn (Attribute $attribute): array => $attribute->toDocument()->getArrayCopy(), $attributes)),
        ]]);
        $this->replies['query'] = static fn (): stdClass => (object) ['cursor' => (object) ['firstBatch' => \array_map(
            static fn (Index $index): object => (object) ['name' => $index->key, 'buildState' => 'ready'],
            $indexes,
        )]];

        $this->adapter()->updateRelationship($collection, $relationship, RelationshipSide::Parent, $update);

        $writes = [];
        foreach ($this->calls as [$method, $arguments]) {
            $created = $method === 'createIndexes' && \is_array($arguments[1] ?? null) && \is_array($arguments[1][0] ?? null) ? $arguments[1][0] : [];
            $write = match ($method) {
                'update' => $arguments[2] ?? null,
                'dropIndexes' => $arguments[1] ?? null,
                'createIndexes' => [$created['name'] ?? null, \array_keys((array) ($created['key'] ?? [])), $created['unique'] ?? false],
                default => null,
            };
            if ($write !== null) {
                $writes[] = [$method, $arguments[0] ?? null, $write];
            }
        }

        $this->assertSame($expected, $writes, 'Only the user indexes over a renamed key are rebuilt on the new field; its relationship index is left to renameIndex');
    }

    public function testAFailedIndexRebuildRestoresTheIndexesAndRenamesTheFieldsBack(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $this->replyWithBooks();
        $this->replies['createIndexes'] = self::failOnCall(2, $failure);
        $this->replies['dropIndexes'] = self::failOnCall(3, new MongoException('index not found with name [by_author_year]', 27));

        try {
            $this->renameAuthor($this->adapter());
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception, 'With every rollback step done the original error is rethrown unchanged');
        }

        $writes = $this->writes();
        $this->assertSame([
            ['update', self::BOOKS, [], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['writer', 'title']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', ['writer', 'year']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', ['author', 'year']],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['author', 'title']],
            ['update', self::BOOKS, ['writer' => ['$exists' => true], 'author' => ['$exists' => false]], ['$rename' => ['writer' => 'author']]],
        ], self::summarise($writes), 'The rebuilt indexes are put back in reverse, tolerating one the failure left missing, then the field is renamed back');
        $rebuiltUnique = $writes[2][2] ?? null;
        $failedKey = $writes[4][2] ?? null;
        $restoredKey = $writes[6][2] ?? null;
        $restoredUnique = $writes[8][2] ?? null;
        $this->assertSame(self::renamedSpecification($failedKey, 'writer', 'author'), $restoredKey, 'The index whose rebuild failed is recreated as it was');
        $this->assertSame(self::renamedSpecification($rebuiltUnique, 'writer', 'author'), $restoredUnique, 'The rebuilt index is recreated as it was');
        $this->assertSame('string', self::partialFilterType($restoredUnique, 'author'), 'The recreated index types its fields by the original attribute names');
    }

    public function testAFailedRestoreIsReportedAsAnIncompleteRollback(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $this->replyWithBooks();
        $this->replies['createIndexes'] = self::failOnCall(2, $failure);
        $this->replies['update'] = self::failOnCall(2, new MongoException('the rename back failed', 1));

        try {
            $this->renameAuthor($this->adapter());
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (DatabaseException $exception) {
            $this->assertSame("Failed to restore the fields and indexes of 'books' (rollback incomplete): the rename back failed | Cause: the index build failed", $exception->getMessage());
            $this->assertSame($failure, $exception->getPrevious());
        }

        $this->assertSame([
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', ['author', 'year']],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['author', 'title']],
            ['update', self::BOOKS, ['writer' => ['$exists' => true], 'author' => ['$exists' => false]], ['$rename' => ['writer' => 'author']]],
        ], \array_slice(self::summarise($this->writes()), 5), 'Every rollback step runs although one fails');
    }

    public function testAFailedJunctionRenameRenamesEachFieldBack(): void
    {
        $failure = new MongoException('the junction rename failed', 1);
        $this->replies['find'] = fn (array $arguments): stdClass => self::batch(match (self::filterOf($arguments)[Storage::UID] ?? null) {
            'books' => [(object) [Storage::UID => 'books', Storage::SEQUENCE => '11']],
            'authors' => [(object) [Storage::UID => 'authors', Storage::SEQUENCE => '22']],
            default => [],
        });
        $this->replies['update'] = self::failOnCall(1, $failure);

        try {
            $this->adapter()->updateRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'authors', twoWayKey: 'books'), RelationshipSide::Parent, new Update(key: 'writers', twoWayKey: 'titles'));
            $this->fail('A failed junction rename must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception);
        }

        $this->assertSame([
            ['update', self::NAMESPACE.'__11_22', [], ['$rename' => ['authors' => 'writers', 'books' => 'titles']]],
            ['update', self::NAMESPACE.'__11_22', ['writers' => ['$exists' => true], 'authors' => ['$exists' => false]], ['$rename' => ['writers' => 'authors']]],
            ['update', self::NAMESPACE.'__11_22', ['titles' => ['$exists' => true], 'books' => ['$exists' => false]], ['$rename' => ['titles' => 'books']]],
        ], self::summarise($this->writes()), 'A rename that may have applied in part is reversed field by field, only where the old field is absent');
    }

    public function testARelationshipRenameUnderSharedTablesMovesOnlyTheOwnersDocumentsAndKeepsTheIndexAnotherTenantLists(): void
    {
        $this->replyWithBooks(tenant: 1, shared: ['Unique_Author_Title']);

        $this->renameAuthor($this->adapter()->setSharedTables(true)->setTenant(1));

        $this->assertContains([Storage::UID => 'books', Storage::TENANT => ['$ne' => 1]], \array_map(self::filterOf(...), $this->argumentsOf('find')));
        $this->assertSame([
            ['update', self::BOOKS, [Storage::TENANT => 1], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', [Storage::TENANT, 'writer', 'year']],
        ], self::summarise($this->writes()), "Only the owner's documents move, and the index another tenant's definition lists stays on the old field");
    }

    public function testASharedTablesRenameWhoseRebuildFailsRestoresOnlyWhatItRebuilt(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $this->replyWithBooks(tenant: 1, shared: ['Unique_Author_Title']);
        $this->replies['createIndexes'] = self::failOnCall(1, $failure);

        try {
            $this->renameAuthor($this->adapter()->setSharedTables(true)->setTenant(1));
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception);
        }

        $this->assertSame([
            ['update', self::BOOKS, [Storage::TENANT => 1], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', [Storage::TENANT, 'writer', 'year']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', [Storage::TENANT, 'author', 'year']],
            ['update', self::BOOKS, ['writer' => ['$exists' => true], 'author' => ['$exists' => false], Storage::TENANT => 1], ['$rename' => ['writer' => 'author']]],
        ], self::summarise($this->writes()), "The rollback restores only the owner's documents and the index it rebuilt");
    }

    public function testARelationshipRenameOfADefinitionWithoutATenantStaysUnscoped(): void
    {
        $this->replyWithBooks(tenant: null);

        $this->renameAuthor($this->adapter()->setSharedTables(true)->setTenant(1));

        $this->assertSame(
            ['update', self::BOOKS, [], ['$rename' => ['author' => 'writer']]],
            self::summarise($this->writes())[0] ?? null,
            "A definition without a tenant is every tenant's, so the rename moves every document",
        );
        $this->assertContains([Storage::UID => 'books', Storage::TENANT => ['$ne' => null]], \array_map(self::filterOf(...), $this->argumentsOf('find')), "The indexes kept are those of every tenant's own definition");
    }

    public function testASharedTablesRenameFailsBeforeAnyWriteWhenTheTenantHasNoDefinition(): void
    {
        $this->replies['find'] = static fn (): stdClass => self::batch([]);

        try {
            $this->renameAuthor($this->adapter()->setSharedTables(true)->setTenant(1));
            $this->fail('A rename whose definition cannot be read must fail');
        } catch (DatabaseException $exception) {
            $this->assertSame('Collection not found', $exception->getMessage());
        }

        $this->assertSame([], $this->writes(), "A missing definition must not widen the rename to every tenant's documents");
        $this->assertSame([[Storage::UID => 'books', Storage::TENANT => ['$in' => [1, null]]]], \array_map(self::filterOf(...), $this->argumentsOf('find')));
    }

    public function testASharedTablesRenamePrefersTheTenantsOwnDefinitionWhicheverRowComesFirst(): void
    {
        $this->replies['find'] = static fn (array $arguments): stdClass => self::isSharedIndexLookup($arguments)
            ? self::batch([])
            : self::batch([self::booksDefinition(null), self::booksDefinition(1)]);
        $this->replyReady(self::booksIndexes());

        $this->renameAuthor($this->adapter()->setSharedTables(true)->setTenant(1));

        $this->assertSame([
            [Storage::UID => 'books', Storage::TENANT => ['$in' => [1, null]]],
            [Storage::UID => 'books', Storage::TENANT => ['$ne' => 1]],
        ], \array_map(self::filterOf(...), $this->argumentsOf('find')));
        $this->assertSame([
            ['update', self::BOOKS, [Storage::TENANT => 1], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', [Storage::TENANT, 'writer', 'title']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', [Storage::TENANT, 'writer', 'year']],
        ], self::summarise($this->writes()), "The tenant's own definition owns the rename although the row without a tenant comes first");
    }

    public function testReversingARenameAfterTheMetadataWasRestoredRecreatesTheIndexTheEngineHeld(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $this->replyWithBooks();
        $this->replies['createIndexes'] = self::failOnCall(1, $failure);

        try {
            $this->adapter()->updateRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'writer', twoWayKey: 'books'), RelationshipSide::Parent, new Update(key: 'author'));
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception);
        }

        $writes = $this->writes();
        $this->assertSame([
            ['update', self::BOOKS, [], ['$rename' => ['writer' => 'author']]],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['author', 'title']],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['writer', 'title']],
            ['update', self::BOOKS, ['author' => ['$exists' => true], 'writer' => ['$exists' => false]], ['$rename' => ['author' => 'writer']]],
        ], self::summarise($writes), 'The metadata already names the target, so the index the engine held is the one on the renamed field');
        $this->assertSame('string', self::partialFilterType($writes[4][2] ?? null, 'writer'), 'The recreated index types the renamed field by the attribute the metadata names');
    }

    public function testAFailedSharedIndexLookupAfterTheRenameRenamesTheFieldsBack(): void
    {
        $failure = new MongoException('the definitions could not be read', 1);
        $this->replies['find'] = static fn (array $arguments): stdClass => self::isSharedIndexLookup($arguments)
            ? throw $failure
            : self::batch([self::booksDefinition(1)]);

        try {
            $this->renameAuthor($this->adapter()->setSharedTables(true)->setTenant(1));
            $this->fail('A failed shared index lookup must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception);
        }

        $this->assertSame([
            ['update', self::BOOKS, [Storage::TENANT => 1], ['$rename' => ['author' => 'writer']]],
            ['update', self::BOOKS, ['writer' => ['$exists' => true], 'author' => ['$exists' => false], Storage::TENANT => 1], ['$rename' => ['writer' => 'author']]],
        ], self::summarise($this->writes()), 'The field renamed before the lookup failed is renamed back');
    }

    public function testARelatedCollectionRenameUnderSharedTablesIsScopedToItsOwnDefinitionsTenant(): void
    {
        $this->replies['find'] = static fn (array $arguments): stdClass => match (true) {
            self::isSharedIndexLookup($arguments) => self::batch([]),
            (self::filterOf($arguments)[Storage::UID] ?? null) === 'books' => self::batch([self::booksDefinition(1)]),
            default => self::batch([(object) [Storage::UID => 'authors', 'indexes' => '[]', 'attributes' => '[]']]),
        };
        $this->replyReady(self::booksIndexes());

        $this->adapter()->setSharedTables(true)->setTenant(1)->updateRelationship('authors', Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'author'), RelationshipSide::Parent, new Update(twoWayKey: 'writer'));

        $this->assertSame([
            [Storage::UID => 'books', Storage::TENANT => ['$in' => [1, null]]],
            [Storage::UID => 'books', Storage::TENANT => ['$ne' => 1]],
        ], \array_map(self::filterOf(...), $this->argumentsOf('find')), "Only the renamed collection's definition is read, once");
        $this->assertSame([
            ['update', self::BOOKS, [Storage::TENANT => 1], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', [Storage::TENANT, 'writer', 'title']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', [Storage::TENANT, 'writer', 'year']],
        ], self::summarise($this->writes()), "The related collection's rename is scoped to the tenant of its own definition");
    }

    public function testASelfRelationshipWhoseKeysBothChangeRenamesEachFieldBack(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $mentor = Relationship::oneToOne(relatedCollection: 'people', key: 'mentor', twoWay: true, twoWayKey: 'mentee');
        $indexes = [
            Index::key(key: '_index_mentor', attributes: ['mentor']),
            Index::key(key: '_index_mentee', attributes: ['mentee']),
            Index::unique(key: 'unique_pair', attributes: ['mentor', 'mentee']),
        ];
        $people = self::definition('people', [
            Attribute::relationship('mentor', $mentor, RelationshipSide::Parent),
            Attribute::relationship('mentee', $mentor->inverse('people'), RelationshipSide::Child),
        ], $indexes, 1);
        $this->replies['find'] = static fn (array $arguments): stdClass => self::batch(self::isSharedIndexLookup($arguments) ? [] : [$people]);
        $this->replyReady($indexes);
        $this->replies['createIndexes'] = self::failOnCall(1, $failure);

        try {
            $this->adapter()->setSharedTables(true)->setTenant(1)->updateRelationship('people', $mentor, RelationshipSide::Parent, new Update(key: 'guide', twoWayKey: 'pupil'));
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception);
        }

        $people = self::NAMESPACE.'_people';
        $this->assertSame([
            ['update', $people, [Storage::TENANT => 1], ['$rename' => ['mentor' => 'guide', 'mentee' => 'pupil']]],
            ['dropIndexes', $people, ['unique_pair']],
            ['createIndexes', $people, 'unique_pair', [Storage::TENANT, 'guide', 'pupil']],
            ['dropIndexes', $people, ['unique_pair']],
            ['createIndexes', $people, 'unique_pair', [Storage::TENANT, 'mentor', 'mentee']],
            ['update', $people, ['guide' => ['$exists' => true], 'mentor' => ['$exists' => false], Storage::TENANT => 1], ['$rename' => ['guide' => 'mentor']]],
            ['update', $people, ['pupil' => ['$exists' => true], 'mentee' => ['$exists' => false], Storage::TENANT => 1], ['$rename' => ['pupil' => 'mentee']]],
        ], self::summarise($this->writes()), 'Both keys of one collection are renamed in one write and renamed back field by field');
    }

    public function testAFailureInTheSecondCollectionIsUndoneBeforeTheFirst(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $book = Relationship::oneToOne(relatedCollection: 'authors', key: 'author', twoWay: true, twoWayKey: 'book');
        $authorIndexes = [
            Index::key(key: '_index_book', attributes: ['book']),
            Index::unique(key: 'unique_book_name', attributes: ['book', 'name']),
        ];
        $authors = self::definition('authors', [
            Attribute::string(key: 'name', size: 64),
            Attribute::relationship('book', $book->inverse('books'), RelationshipSide::Child),
        ], $authorIndexes, null);
        $this->replies['find'] = static fn (array $arguments): stdClass => self::batch(match (self::filterOf($arguments)[Storage::UID] ?? null) {
            'books' => [self::booksDefinition(null)],
            'authors' => [$authors],
            default => [],
        });
        $this->replyReady([...self::booksIndexes(), ...$authorIndexes]);
        $this->replies['createIndexes'] = self::failOnCall(3, $failure);

        try {
            $this->adapter()->updateRelationship('books', $book, RelationshipSide::Parent, new Update(key: 'writer', twoWayKey: 'work'));
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (MongoException $exception) {
            $this->assertSame($failure, $exception);
        }

        $authors = self::NAMESPACE.'_authors';
        $this->assertSame([
            ['update', self::BOOKS, [], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['writer', 'title']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', ['writer', 'year']],
            ['update', $authors, [], ['$rename' => ['book' => 'work']]],
            ['dropIndexes', $authors, ['unique_book_name']],
            ['createIndexes', $authors, 'unique_book_name', ['work', 'name']],
            ['dropIndexes', $authors, ['unique_book_name']],
            ['createIndexes', $authors, 'unique_book_name', ['book', 'name']],
            ['update', $authors, ['work' => ['$exists' => true], 'book' => ['$exists' => false]], ['$rename' => ['work' => 'book']]],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', ['author', 'year']],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['author', 'title']],
            ['update', self::BOOKS, ['writer' => ['$exists' => true], 'author' => ['$exists' => false]], ['$rename' => ['writer' => 'author']]],
        ], self::summarise($this->writes()), 'The undo log is walked in strict reverse, so the related collection is put back whole before this one');
    }

    public function testAFailedDropDuringTheRollbackSkipsItsCreateAndIsReportedIncomplete(): void
    {
        $failure = new MongoException('the index build failed', 67);
        $this->replyWithBooks();
        $this->replies['createIndexes'] = self::failOnCall(2, $failure);
        $this->replies['dropIndexes'] = self::failOnCall(3, new MongoException('not authorized to drop the index', 13));

        try {
            $this->renameAuthor($this->adapter());
            $this->fail('A failed index rebuild must fail the relationship update');
        } catch (DatabaseException $exception) {
            $this->assertSame("Failed to restore the fields and indexes of 'books' (rollback incomplete): not authorized to drop the index | Cause: the index build failed", $exception->getMessage());
            $this->assertSame($failure, $exception->getPrevious());
        }

        $this->assertSame([
            ['update', self::BOOKS, [], ['$rename' => ['author' => 'writer']]],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['writer', 'title']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['createIndexes', self::BOOKS, 'by_author_year', ['writer', 'year']],
            ['dropIndexes', self::BOOKS, ['by_author_year']],
            ['dropIndexes', self::BOOKS, ['unique_author_title']],
            ['createIndexes', self::BOOKS, 'unique_author_title', ['author', 'title']],
            ['update', self::BOOKS, ['writer' => ['$exists' => true], 'author' => ['$exists' => false]], ['$rename' => ['writer' => 'author']]],
        ], self::summarise($this->writes()), 'An index whose drop fails is not created over it, and the rollback carries on');
    }

    /**
     * @param  array<mixed>  $arguments
     * @return array<mixed>
     */
    private static function filterOf(array $arguments): array
    {
        $filter = $arguments[1] ?? [];

        return \is_array($filter) ? $filter : [];
    }

    /**
     * @param  list<object>  $documents
     */
    private static function batch(array $documents): stdClass
    {
        return (object) ['cursor' => (object) ['firstBatch' => $documents, 'id' => 0]];
    }

    /**
     * @return list<list<mixed>>
     */
    private function argumentsOf(string $method): array
    {
        $calls = \array_filter($this->calls, static fn (array $call): bool => $call[0] === $method);

        return \array_values(\array_map(static fn (array $call): array => $call[1], $calls));
    }

    /**
     * @param  list<mixed>  $arguments
     */
    private function record(string $method, array $arguments): mixed
    {
        $this->calls[] = [$method, $arguments];
        $reply = $this->replies[$method] ?? null;

        return $reply !== null ? $reply($arguments) : null;
    }

    /**
     * The books definition, of the given tenant, with a relationship `author` its user indexes cover, and the
     * definitions of other tenants listing the given index keys.
     *
     * @param  list<string>  $shared
     */
    private function replyWithBooks(int|string|null $tenant = null, array $shared = []): void
    {
        $this->replies['find'] = static fn (array $arguments): stdClass => self::isSharedIndexLookup($arguments)
            ? self::batch($shared === [] ? [] : [(object) ['indexes' => \json_encode(\array_map(static fn (string $key): array => ['$id' => $key], $shared))]])
            : self::batch([self::booksDefinition($tenant)]);
        $this->replyReady(self::booksIndexes());
    }

    /**
     * @param  list<Index>  $indexes
     */
    private function replyReady(array $indexes): void
    {
        $this->replies['query'] = static fn (): stdClass => (object) ['cursor' => (object) ['firstBatch' => \array_map(
            static fn (Index $index): object => (object) ['name' => $index->key, 'buildState' => 'ready'],
            $indexes,
        )]];
    }

    /**
     * @param  array<mixed>  $arguments
     */
    private static function isSharedIndexLookup(array $arguments): bool
    {
        $tenant = self::filterOf($arguments)[Storage::TENANT] ?? null;

        return \is_array($tenant) && \array_key_exists('$ne', $tenant);
    }

    private static function booksDefinition(int|string|null $tenant): object
    {
        $author = Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books');

        return self::definition('books', [
            Attribute::string(key: 'title', size: 64),
            Attribute::integer(key: 'year'),
            Attribute::relationship('author', $author, RelationshipSide::Parent),
        ], self::booksIndexes(), $tenant);
    }

    /**
     * @return list<Index>
     */
    private static function booksIndexes(): array
    {
        return [
            Index::key(key: '_index_author', attributes: ['author']),
            Index::unique(key: 'unique_author_title', attributes: ['author', 'title']),
            Index::key(key: 'by_author_year', attributes: ['author', 'year']),
        ];
    }

    /**
     * A metadata row as the engine stores it.
     *
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     */
    private static function definition(string $collection, array $attributes, array $indexes, int|string|null $tenant): object
    {
        $definition = [
            Storage::UID => $collection,
            'indexes' => \json_encode(\array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $indexes)),
            'attributes' => \json_encode(\array_map(static fn (Attribute $attribute): array => $attribute->toDocument()->getArrayCopy(), $attributes)),
        ];
        if ($tenant !== null) {
            $definition[Storage::TENANT] = $tenant;
        }

        return (object) $definition;
    }

    private function renameAuthor(Mongo $adapter): void
    {
        $adapter->updateRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books'), RelationshipSide::Parent, new Update(key: 'writer'));
    }

    /**
     * @return Closure(list<mixed>): null
     */
    private static function failOnCall(int $call, Throwable $exception): Closure
    {
        $calls = 0;

        return static function () use (&$calls, $call, $exception): null {
            $calls++;
            if ($calls === $call) {
                throw $exception;
            }

            return null;
        };
    }

    /**
     * Each write in order: an update as its collection, filter and update, an index drop as its collection and
     * names, an index build as its collection and first specification.
     *
     * @return list<array{0: string, 1: mixed, 2: mixed, 3?: mixed}>
     */
    private function writes(): array
    {
        $writes = [];
        foreach ($this->calls as [$method, $arguments]) {
            $write = match ($method) {
                'update' => [$method, $arguments[0] ?? null, $arguments[1] ?? null, $arguments[2] ?? null],
                'dropIndexes' => [$method, $arguments[0] ?? null, $arguments[1] ?? null],
                'createIndexes' => [$method, $arguments[0] ?? null, \is_array($arguments[1] ?? null) ? ($arguments[1][0] ?? null) : null],
                default => null,
            };
            if ($write !== null) {
                $writes[] = $write;
            }
        }

        return $writes;
    }

    /**
     * The writes with each index build reduced to its name and key fields.
     *
     * @param  list<array{0: string, 1: mixed, 2: mixed, 3?: mixed}>  $writes
     * @return list<list<mixed>>
     */
    private static function summarise(array $writes): array
    {
        return \array_map(static function (array $write): array {
            if ($write[0] !== 'createIndexes') {
                return $write;
            }

            $specification = \is_array($write[2]) ? $write[2] : [];

            return [$write[0], $write[1], $specification['name'] ?? null, \array_keys(\is_array($specification['key'] ?? null) ? $specification['key'] : [])];
        }, $writes);
    }

    /**
     * @return array<mixed>
     */
    private static function renamedSpecification(mixed $specification, string $from, string $to): array
    {
        $specification = \is_array($specification) ? $specification : [];
        foreach (['key', 'partialFilterExpression'] as $part) {
            if (! \is_array($specification[$part] ?? null)) {
                continue;
            }

            $renamed = [];
            foreach ($specification[$part] as $field => $value) {
                $renamed[$field === $from ? $to : $field] = $value;
            }
            $specification[$part] = $renamed;
        }

        return $specification;
    }

    private static function partialFilterType(mixed $specification, string $field): mixed
    {
        $filter = \is_array($specification) && \is_array($specification['partialFilterExpression'] ?? null) ? $specification['partialFilterExpression'] : [];
        $condition = $filter[$field] ?? null;

        return \is_array($condition) ? ($condition['$type'] ?? null) : null;
    }

    private function replyWithIndexMetadata(): void
    {
        $this->replies['find'] = static fn (): stdClass => self::batch([(object) [
            Storage::UID => 'books',
            'indexes' => \json_encode([['$id' => 'by_title', 'key' => 'by_title', 'type' => 'key', 'attributes' => ['title']]]),
            'attributes' => \json_encode([['$id' => 'title', 'key' => 'title', 'type' => 'string']]),
        ]]);
    }

    private function adapter(): Mongo
    {
        $client = new class ($this->record(...)) extends Client {
            /**
             * @param  Closure(string, list<mixed>): mixed  $record
             */
            public function __construct(private readonly Closure $record)
            {
            }

            #[\Override]
            public function connect(): self
            {
                ($this->record)('connect', []);

                return $this;
            }

            #[\Override]
            public function close(): void
            {
            }

            /**
             * @param  array<mixed>  $filters
             * @param  array<mixed>  $options
             */
            #[\Override]
            public function find(string $collection, array $filters = [], array $options = []): stdClass
            {
                $reply = ($this->record)('find', [$collection, $filters, $options]);

                return $reply instanceof stdClass ? $reply : (object) ['cursor' => (object) ['firstBatch' => [], 'id' => 0]];
            }

            #[\Override]
            public function getMore(int $cursorId, string $collection, int $batchSize = 25): stdClass
            {
                $reply = ($this->record)('getMore', [$cursorId, $collection, $batchSize]);

                return $reply instanceof stdClass ? $reply : (object) ['cursor' => (object) ['nextBatch' => [], 'id' => 0]];
            }

            /**
             * @param  array<mixed>  $where
             * @param  array<mixed>  $updates
             * @param  array<mixed>  $options
             */
            #[\Override]
            public function update(string $collection, array $where = [], array $updates = [], array $options = [], bool $multi = false): int
            {
                $reply = ($this->record)('update', [$collection, $where, $updates, $options, $multi]);

                return \is_int($reply) ? $reply : 1;
            }

            /**
             * @param  array<mixed>  $indexes
             * @param  array<mixed>  $options
             */
            #[\Override]
            public function createIndexes(string $collection, array $indexes, array $options = []): bool
            {
                $reply = ($this->record)('createIndexes', [$collection, $indexes, $options]);

                return \is_bool($reply) ? $reply : true;
            }

            /**
             * @param  array<mixed>  $document
             * @param  array<mixed>  $options
             * @return array<mixed>
             */
            #[\Override]
            public function insert(string $collection, array $document, array $options = []): array
            {
                ($this->record)('insert', [$collection, $document, $options]);

                return $document;
            }

            /**
             * @param  array<mixed>  $indexes
             * @param  array<mixed>  $options
             */
            #[\Override]
            public function dropIndexes(string $collection, array $indexes, array $options = []): self
            {
                ($this->record)('dropIndexes', [$collection, $indexes, $options]);

                return $this;
            }

            /**
             * @param  array<mixed>  $command
             * @return stdClass|array<mixed>|int
             */
            #[\Override]
            public function query(array $command, ?string $db = null): stdClass|array|int
            {
                $reply = ($this->record)('query', [$command, $db]);

                return $reply instanceof stdClass || \is_array($reply) || \is_int($reply) ? $reply : 1;
            }
        };

        $authorization = new Authorization();
        $authorization->disable();

        $adapter = new Mongo($client);
        $adapter->setAuthorization($authorization);
        $adapter->setNamespace(self::NAMESPACE);

        return $adapter;
    }
}
