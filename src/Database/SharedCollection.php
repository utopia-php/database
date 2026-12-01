<?php

namespace Utopia\Database;

/**
 * A clone of a cached collection definition. It shares its attribute and index documents with the definition's
 * kept model, and gets its own copies of a list the first time something reads that list raw, so writes to one
 * clone's nested documents never reach another. Writing through a reference to an element is not supported, as
 * reads go through offsetGet().
 *
 * @internal
 */
final class SharedCollection extends Collection
{
    #[\Override]
    public function offsetGet(mixed $key): mixed
    {
        $this->unshare($key);

        return parent::offsetGet($key);
    }

    #[\Override]
    public function getIterator(): \Iterator
    {
        $this->unshareAll();

        return parent::getIterator();
    }
}
