<?php

namespace Tests\Unit\Attributes;

use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Limits;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Validator\Authorization;

final class CheckAttributeTest extends TestCase
{
    public function testAnAttributeWithinTheLimitPasses(): void
    {
        $database = $this->database($this->attributes(self::limit() - 1));

        $this->assertTrue($database->checkAttribute('items', Attribute::string('last', 16)));
    }

    public function testAnAttributeOverTheLimitIsRefused(): void
    {
        $database = $this->database($this->attributes(self::limit()));

        $this->expectException(LimitException::class);

        $database->checkAttribute('items', Attribute::string('overTheLimit', 16));
    }

    /**
     * How many attributes the adapter below allows, which it derives from the metadata
     * definition -- so a fixture counting them by hand goes stale the moment that grows.
     */
    private static function limit(): int
    {
        return \count(Database::collectionDefinition()->attributes());
    }

    /**
     * @return list<Attribute>
     */
    private function attributes(int $count): array
    {
        $attributes = [];

        for ($i = 0; $i < $count; $i++) {
            $attributes[] = Attribute::string('attribute'.$i, 16);
        }

        return $attributes;
    }

    public function testPendingAttributesCountTowardsTheLimit(): void
    {
        // The harness caps attributes at the smallest number that still lets the metadata
        // collection exist, so a user collection may hold as many as that definition does.
        // Filled to there, the pending one and the new one are each over it. Counted rather
        // than written out: an attribute added to the definition raises the cap, and a
        // literal here would stop failing without anyone noticing.
        $attributes = \array_map(
            static fn (int $i): Attribute => Attribute::string('a'.$i, 16),
            \range(1, \count(Database::collectionDefinition()->attributes())),
        );

        $database = $this->database($attributes);

        $this->expectException(LimitException::class);

        $database->checkAttribute('items', Attribute::string('new', 16), [Attribute::string('pending', 16)]);
    }

    public function testCheckingDoesNotStoreTheAttribute(): void
    {
        $database = $this->database([Attribute::string('first', 16)]);

        $database->checkAttribute('items', Attribute::string('second', 16));

        $this->assertSame(['first'], \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            $database->getCollection('items')->attributes(),
        ));
    }

    public function testAMissingCollectionIsNotFound(): void
    {
        $this->expectException(NotFoundException::class);

        $this->database([])->checkAttribute('missing', Attribute::string('first', 16));
    }

    /**
     * @param  list<Attribute>  $attributes
     */
    private function database(array $attributes): Database
    {
        $adapter = new class () extends Memory {
            #[\Override]
            public function limits(): Limits
            {
                $limits = parent::limits();

                return new Limits(
                    string: $limits->string,
                    varchar: $limits->varchar,
                    integer: $limits->integer,
                    bigInteger: $limits->bigInteger,
                    attributes: $limits->defaultAttributes + \count(Database::collectionDefinition()->attributes()),
                    indexes: $limits->indexes,
                    defaultAttributes: $limits->defaultAttributes,
                    defaultIndexes: $limits->defaultIndexes,
                    indexLength: $limits->indexLength,
                    uidLength: $limits->uidLength,
                    documentSize: $limits->documentSize,
                    minDateTime: $limits->minDateTime,
                    maxDateTime: $limits->maxDateTime,
                    idType: $limits->idType,
                    keywords: $limits->keywords,
                    internalIndexKeys: $limits->internalIndexKeys,
                );
            }
        };
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization(new Authorization())
            ->setDatabase('check_attribute')
            ->setNamespace('check_attribute_'.\uniqid());
        $database->create();
        $database->createCollection(Collection::create('items', attributes: $attributes));

        return $database;
    }
}
