<?php

namespace Tests\Unit\Adapter;

use Utopia\Database\Database;
use Utopia\Database\Filter\Codec;

/**
 * A codec whose decode reads a document through a database handle of its own, as a key lookup does.
 */
final class LookupCodec implements Codec
{
    /**
     * @var list<mixed> What each decode read
     */
    public array $read = [];

    public function __construct(private readonly Database $database)
    {
    }

    #[\Override]
    public function name(): string
    {
        return 'lookup';
    }

    #[\Override]
    public function encode(mixed $value): mixed
    {
        return $value;
    }

    #[\Override]
    public function decode(mixed $value): mixed
    {
        $this->read[] = $this->database->getDocument('lookups', 'key')->getAttribute('value');

        return $value;
    }
}
