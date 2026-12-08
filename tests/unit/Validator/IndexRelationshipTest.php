<?php

namespace Tests\Unit\Validator;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Unit\Support\Profiles;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Index;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipSide;
use Utopia\Database\Validator\IndexDefinition;

final class IndexRelationshipTest extends TestCase
{
    private const array CAPABILITIES = [
        Capability::DefinedAttributes,
        Capability::IndexIdentical,
        Capability::IndexKey,
        Capability::IndexUnique,
    ];

    /**
     * @return array<string, array{Attribute}>
     */
    public static function sidesWithoutValue(): array
    {
        return [
            'many to many parent' => [self::parent(Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books'))],
            'many to many child' => [self::child(Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books'))],
            'one to many parent' => [self::parent(Relationship::oneToMany(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books'))],
            'one way one to one child' => [self::child(Relationship::oneToOne(relatedCollection: 'authors', twoWayKey: 'books'))],
            'many to one child' => [self::child(Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books'))],
        ];
    }

    /**
     * @return array<string, array{Attribute}>
     */
    public static function sidesWithValue(): array
    {
        return [
            'one to one parent' => [self::parent(Relationship::oneToOne(relatedCollection: 'authors', twoWayKey: 'books'))],
            'two way one to one child' => [self::child(Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books'))],
            'one to many child' => [self::child(Relationship::oneToMany(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books'))],
            'many to one parent' => [self::parent(Relationship::manyToOne(relatedCollection: 'authors', twoWayKey: 'books'))],
        ];
    }

    #[DataProvider('sidesWithoutValue')]
    public function testARelationshipSideWithoutAValueIsRefused(Attribute $relationship): void
    {
        $index = Index::key(key: 'by_relationship', attributes: [$relationship->key]);
        $validator = $this->validator($relationship);

        $this->assertFalse($validator->checkRelationshipIndexes($index), 'an index on a side that stores no value must be refused');
        $this->assertSame(
            'Index attribute "'.$relationship->key.'" is a relationship that stores no value on this collection',
            $validator->getDescription(),
        );
    }

    #[DataProvider('sidesWithoutValue')]
    public function testARelationshipSideWithoutAValueIsRefusedBesideAStoredAttribute(Attribute $relationship): void
    {
        $index = Index::unique(key: 'by_title_and_relationship', attributes: ['title', $relationship->key]);
        $validator = $this->validator($relationship);

        $this->assertFalse($validator->checkRelationshipIndexes($index), 'any attribute on a side that stores no value refuses the index');
        $this->assertSame(
            'Index attribute "'.$relationship->key.'" is a relationship that stores no value on this collection',
            $validator->getDescription(),
        );
    }

    #[DataProvider('sidesWithoutValue')]
    public function testIsValidDoesNotRefuseARelationshipSideWithoutAValue(Attribute $relationship): void
    {
        $index = Index::key(key: 'by_relationship', attributes: [$relationship->key]);
        $validator = $this->validator($relationship);

        $this->assertTrue($validator->isValid($index), 'isValid() must not refuse a stored index on a side without a value: '.$validator->getDescription());
    }

    #[DataProvider('sidesWithValue')]
    public function testARelationshipSideWithAValueIsAccepted(Attribute $relationship): void
    {
        $index = Index::key(key: 'by_relationship', attributes: [$relationship->key]);
        $validator = $this->validator($relationship);

        $this->assertTrue($validator->checkRelationshipIndexes($index), 'an index on a side that stores a value must be accepted: '.$validator->getDescription());
        $this->assertTrue($validator->isValid($index), $validator->getDescription());
    }

    #[DataProvider('sidesWithValue')]
    public function testARelationshipSideWithAValueIsAcceptedBesideAString(Attribute $relationship): void
    {
        $index = Index::unique(key: 'by_relationship_and_title', attributes: [$relationship->key, 'title']);
        $validator = $this->validator($relationship);

        $this->assertTrue($validator->checkRelationshipIndexes($index), 'a relationship with a value may share an index with a string: '.$validator->getDescription());
        $this->assertTrue($validator->isValid($index), $validator->getDescription());
    }

    public function testAnIndexWithoutRelationshipsIsAccepted(): void
    {
        $validator = $this->validator(self::child(Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, twoWayKey: 'books')));

        $this->assertTrue($validator->checkRelationshipIndexes(Index::key(key: 'by_title', attributes: ['title'])), $validator->getDescription());
    }

    private function validator(Attribute $relationship): IndexDefinition
    {
        return new IndexDefinition(
            [Attribute::string(key: 'title', size: 64), $relationship],
            [],
            Profiles::of(capabilities: self::CAPABILITIES, indexLength: 768),
        );
    }

    private static function parent(Relationship $relationship): Attribute
    {
        return Attribute::relationship('writer', $relationship, RelationshipSide::Parent);
    }

    private static function child(Relationship $relationship): Attribute
    {
        $parent = Attribute::relationship('writer', $relationship, RelationshipSide::Parent)->relationship;
        self::assertNotNull($parent);

        return Attribute::relationship('books', $parent->inverse('books'), RelationshipSide::Child);
    }
}
