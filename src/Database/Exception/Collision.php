<?php

namespace Utopia\Database\Exception;

use Utopia\Database\Exception;

/**
 * A create of an upsert batch that a concurrent write stored first, raised by the batch's write inside its
 * transaction, which it rolls back whole, so the batch can run again as an update.
 *
 * @internal
 */
final class Collision extends Exception
{
    /**
     * @param  array<string, true>  $created  The upsertKey() of each document the batch created
     */
    public function __construct(public readonly Duplicate $duplicate, public readonly array $created)
    {
        parent::__construct($duplicate->getMessage(), $duplicate->state ?? $duplicate->getCode(), $duplicate);
    }
}
