<?php

namespace Tests\Unit\Validator;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Unit\Support\Profiles;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipSide;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;
use Utopia\Database\Validator\IndexDefinition;

final class IndexRelationshipLengthTest extends TestCase
{
    private const array CAPABILITIES = [
        Capability::DefinedAttributes,
        Capability::IndexIdentical,
        Capability::IndexKey,
        Capability::IndexUnique,
    ];

    private const int MARIADB_MAX_INDEX_LENGTH = 768;

    private const string RELATIONSHIP = 'writer';

    private const string TITLE = 'title';

    /**
     * @return array<string, array{list<string>}>
     */
    public static function orders(): array
    {
        return [
            'relationship first' => [[self::RELATIONSHIP, self::TITLE]],
            'relationship last' => [[self::TITLE, self::RELATIONSHIP]],
        ];
    }

    /**
     * @return array<string, array{Closure(): Adapter}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [static fn (): Adapter => new Memory()],
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:'))],
        ];
    }

    /**
     * @param  list<string>  $attributes
     */
    #[DataProvider('orders')]
    public function testACompositeOverTheMaximumIsRefused(array $attributes): void
    {
        $validator = $this->validator(self::MARIADB_MAX_INDEX_LENGTH - Database::LENGTH_KEY + 1, self::MARIADB_MAX_INDEX_LENGTH);

        $this->assertFalse($validator->isValid(Index::unique(key: 'by_writer_and_title', attributes: $attributes)), 'a relationship must count at its column width');
        $this->assertSame('Index length is longer than the maximum: '.self::MARIADB_MAX_INDEX_LENGTH, $validator->getDescription());
    }

    /**
     * @param  list<string>  $attributes
     */
    #[DataProvider('orders')]
    public function testACompositeAtTheMaximumIsAccepted(array $attributes): void
    {
        $validator = $this->validator(self::MARIADB_MAX_INDEX_LENGTH - Database::LENGTH_KEY, self::MARIADB_MAX_INDEX_LENGTH);

        $this->assertTrue($validator->isValid(Index::unique(key: 'by_writer_and_title', attributes: $attributes)), $validator->getDescription());
    }

    public function testAnAdapterWithoutAMaximumAcceptsAnyComposite(): void
    {
        $validator = $this->validator(self::MARIADB_MAX_INDEX_LENGTH, 0);

        $this->assertTrue(
            $validator->isValid(Index::unique(key: 'by_writer_and_title', attributes: [self::RELATIONSHIP, self::TITLE])),
            $validator->getDescription(),
        );
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testCreatingACompositeOverTheMaximumIsRefused(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $maximum = $database->getAdapter()->limits()->indexLength;
        $this->createBooks($database, $maximum - Database::LENGTH_KEY + 1);

        try {
            $database->createIndex('books', Index::unique(key: 'by_author_and_title', attributes: ['author', self::TITLE]));
            $this->fail('a relationship and string composite over the maximum index length must be refused');
        } catch (IndexException $error) {
            $this->assertSame('Index length is longer than the maximum: '.$maximum, $error->getMessage());
        }

        $this->assertSame([], $this->userIndexKeys($database));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testCreatingACompositeAtTheMaximumSucceeds(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $this->createBooks($database, $database->getAdapter()->limits()->indexLength - Database::LENGTH_KEY);

        $database->createIndex('books', Index::unique(key: 'by_author_and_title', attributes: ['author', self::TITLE]));

        $this->assertSame(['by_author_and_title'], $this->userIndexKeys($database));
    }

    private function validator(int $titleSize, int $maximum): IndexDefinition
    {
        $relationship = Attribute::relationship(
            self::RELATIONSHIP,
            Relationship::manyToOne(relatedCollection: 'authors', twoWayKey: 'books'),
            RelationshipSide::Parent,
        );

        return new IndexDefinition(
            [Attribute::string(key: self::TITLE, size: $titleSize), $relationship],
            [],
            Profiles::of(capabilities: self::CAPABILITIES, indexLength: $maximum),
        );
    }

    private function createBooks(Database $database, int $titleSize): void
    {
        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: self::TITLE, size: $titleSize)], permissions: self::permissions()));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
    }

    /**
     * @return list<string>
     */
    private function userIndexKeys(Database $database): array
    {
        $keys = [];
        foreach ($database->getCollection('books')->indexes() as $index) {
            if (! \str_starts_with($index->key, '_')) {
                $keys[] = $index->key;
            }
        }

        return $keys;
    }

    /**
     * @return list<string>
     */
    private static function permissions(): array
    {
        return [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
    }

    private function database(Adapter $adapter): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization($authorization)
            ->setDatabase('relationship_index_length')
            ->setNamespace('relationship_index_length_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));

        return $database;
    }
}
