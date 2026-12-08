<?php

namespace Tests\Unit\Attributes;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Index;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

final class StoredIndexRevalidationTest extends TestCase
{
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
     * @param  \Closure(): Adapter  $factory
     */
    #[DataProvider('adapters')]
    public function testAttributesUpdateOverTwinsAShrinkLeft(\Closure $factory): void
    {
        $database = $this->shrunk($factory());

        $this->assertSame(
            [
                ['pair', 'unique', ['a']],
                ['single', 'key', ['a']],
                ['abc', 'key', ['a', 'b']],
                ['ba', 'key', ['b', 'a']],
            ],
            \array_map(
                static fn (Index $index): array => [$index->key, $index->type->value, $index->attributes],
                $database->getCollection('people')->indexes(),
            ),
            'the shrink must leave a unique/key twin on [a] and a reordered twin on [a, b]',
        );

        $this->assertSame(128, $database->updateAttribute('people', 'a', new Update(size: 128))->size);
        $this->assertSame(128, $database->updateAttribute('people', 'b', new Update(size: 128))->size);
        $this->assertSame(128, $this->stored($database, 'a')->size);
        $this->assertSame(128, $this->stored($database, 'b')->size);
    }

    public function testStoredRevalidationStillRefusesAnIndexOverTheLengthLimit(): void
    {
        $database = $this->shrunk(new Memory());

        try {
            $database->updateAttribute('people', 'a', new Update(size: 1000));
            $this->fail('Expected growing a past the index length limit to be refused');
        } catch (IndexException $error) {
            $this->assertSame('Index length is longer than the maximum: 1024', $error->getMessage());
        }

        $this->assertSame(64, $this->stored($database, 'a')->size);
    }

    private function shrunk(Adapter $adapter): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());

        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization($authorization)
            ->setDatabase('revalidation')
            ->setNamespace('revalidation_'.\uniqid());
        $database->create();

        $database->createCollection(Collection::create(
            id: 'people',
            attributes: [
                Attribute::string(key: 'a', size: 64),
                Attribute::string(key: 'x', size: 64),
                Attribute::string(key: 'b', size: 64),
                Attribute::string(key: 'c', size: 64),
            ],
            indexes: [
                Index::unique(key: 'pair', attributes: ['a', 'x']),
                Index::key(key: 'single', attributes: ['a']),
                Index::key(key: 'abc', attributes: ['a', 'b', 'c']),
                Index::key(key: 'ba', attributes: ['b', 'a']),
            ],
        ));

        $database->deleteAttribute('people', 'x');
        $database->deleteAttribute('people', 'c');

        return $database;
    }

    private function stored(Database $database, string $key): Attribute
    {
        foreach ($database->getCollection('people')->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute;
            }
        }

        $this->fail('Attribute '.$key.' is not stored');
    }
}
