<?php

namespace Utopia\Database\Exception;

/**
 * A Duplicate whose colliding key the engine named, and it is the document ID's. A duplicate on another internal key,
 * or on a key the adapter cannot read, stays a plain Duplicate.
 *
 * @internal
 */
final class Identifier extends Duplicate
{
}
