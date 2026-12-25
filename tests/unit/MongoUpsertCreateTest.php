<?php

namespace Tests\Unit;

use Closure;
use PHPUnit\Framework\TestCase;
use Utopia\Database\Adapter\Mongo;
use Utopia\Database\Change;
use Utopia\Database\Document;
use Utopia\Database\Storage;
use Utopia\Mongo\Client;

/**
 * An upsert creates a document only when no document is stored under its id: the create matches no stored document,
 * so it always inserts, and a document another writer created first fails it on the unique id or sequence instead of
 * being overwritten.
 */
final class MongoUpsertCreateTest extends TestCase
{
    private const string COLLECTION = 'orders';

    /**
     * @var array<int, array<string, mixed>>
     */
    private array $operations = [];

    public function testACreateMatchesOnlyTheDocumentItInserts(): void
    {
        $this->createAdapter()->upsertDocuments($this->collection(), [new Change(new Document(), $this->document('created'))]);

        $filter = $this->filter(0);
        $this->assertSame([Storage::SEQUENCE, Storage::UID], \array_keys($filter));
        $this->assertIsString($filter[Storage::SEQUENCE]);
        $this->assertNotSame('', $filter[Storage::SEQUENCE]);
        $this->assertSame(['$exists' => false], $filter[Storage::UID], 'No stored document lacks an id, so the create inserts');
        $this->assertSame('created', $this->set(0)[Storage::UID], 'The inserted document is given its id');
        $this->assertArrayNotHasKey('$setOnInsert', $this->update(0), 'The inserted sequence is the one matched on');
    }

    public function testACreateGivenTheSequenceOfAStoredDocumentInsertsInsteadOfMatchingIt(): void
    {
        $document = $this->document('created')->setAttribute(Document::SEQUENCE, 'given');

        $this->createAdapter()->upsertDocuments($this->collection(), [new Change(new Document(), $document)]);

        $filter = $this->filter(0);
        $this->assertSame('given', $filter[Storage::SEQUENCE], 'The inserted document keeps the sequence it was given');
        $this->assertSame(['$exists' => false], $filter[Storage::UID], 'A document stored under the same id and sequence is not matched, so the insert fails on it');
    }

    public function testAnUpdateMatchesTheStoredDocumentByItsId(): void
    {
        $this->createAdapter()->upsertDocuments($this->collection(), [new Change($this->document('stored'), $this->document('stored'))]);

        $this->assertSame([Storage::UID => 'stored'], $this->filter(0));
    }

    private function collection(): Document
    {
        return new Document([Document::ID => self::COLLECTION]);
    }

    private function document(string $id): Document
    {
        return new Document([
            Document::ID => $id,
            Document::CREATED_AT => '2026-01-01 00:00:00.000',
            Document::UPDATED_AT => '2026-01-01 00:00:00.000',
            Document::PERMISSIONS => [],
            'name' => $id,
        ]);
    }

    /**
     * @return array<string, mixed>
     */
    private function filter(int $index): array
    {
        /** @var array<string, mixed> $filter */
        $filter = $this->operations[$index]['filter'];

        return $filter;
    }

    /**
     * @return array<string, mixed>
     */
    private function set(int $index): array
    {
        /** @var array<string, mixed> $set */
        $set = $this->update($index)['$set'];

        return $set;
    }

    /**
     * @return array<string, mixed>
     */
    private function update(int $index): array
    {
        /** @var array<string, mixed> $update */
        $update = $this->operations[$index]['update'];

        return $update;
    }

    private function createAdapter(): Mongo
    {
        $record = function (array $operations): void {
            /** @var array<int, array<string, mixed>> $typed */
            $typed = $operations;
            $this->operations = $typed;
        };

        $client = new class ($record) extends Client {
            /**
             * @param  Closure(array<int, array<string, mixed>>): void  $record
             */
            public function __construct(private readonly Closure $record)
            {
            }

            #[\Override]
            public function connect(): self
            {
                return $this;
            }

            #[\Override]
            public function close(): void
            {
            }

            /**
             * @param  array<int, array<string, mixed>>  $operations
             * @param  array<mixed>  $options
             */
            #[\Override]
            public function upsert(string $collection, array $operations, array $options = []): int
            {
                ($this->record)($operations);

                return \count($operations);
            }
        };

        $adapter = new Mongo($client);
        $adapter->setNamespace('tenants');

        return $adapter;
    }
}
