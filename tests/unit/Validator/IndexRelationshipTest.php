<?php

namespace Tests\Unit\Validator;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use Tests\Unit\Support\Profiles;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Index;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Validator\IndexDefinition;
use Utopia\Query\Schema\ColumnType;

final class IndexRelationshipTest extends TestCase
{
    private const array CAPABILITIES = [
        Capability::DefinedAttributes,
        Capability::IndexIdentical,
        Capability::IndexKey,
        Capability::IndexUnique,
    ];

    private const array SCHEMALESS = [
        Capability::IndexIdentical,
        Capability::IndexKey,
        Capability::IndexUnique,
    ];

    private const string JUNCTION = 'its value is stored in a junction collection.';

    private const string RELATED = 'its value is stored on the related collection.';

    private const string MISSING = 'its relationship definition is missing.';

    /**
     * @return array<string, array{RelationshipType, RelationshipSide, bool, ?string}>
     */
    public static function sides(): array
    {
        return [
            'one to one parent two way' => [RelationshipType::OneToOne, RelationshipSide::Parent, true, null],
            'one to one parent one way' => [RelationshipType::OneToOne, RelationshipSide::Parent, false, null],
            'one to one child two way' => [RelationshipType::OneToOne, RelationshipSide::Child, true, null],
            'one to one child one way' => [RelationshipType::OneToOne, RelationshipSide::Child, false, self::RELATED],
            'one to many parent two way' => [RelationshipType::OneToMany, RelationshipSide::Parent, true, self::RELATED],
            'one to many parent one way' => [RelationshipType::OneToMany, RelationshipSide::Parent, false, self::RELATED],
            'one to many child two way' => [RelationshipType::OneToMany, RelationshipSide::Child, true, null],
            'one to many child one way' => [RelationshipType::OneToMany, RelationshipSide::Child, false, null],
            'many to one parent two way' => [RelationshipType::ManyToOne, RelationshipSide::Parent, true, null],
            'many to one parent one way' => [RelationshipType::ManyToOne, RelationshipSide::Parent, false, null],
            'many to one child two way' => [RelationshipType::ManyToOne, RelationshipSide::Child, true, self::RELATED],
            'many to one child one way' => [RelationshipType::ManyToOne, RelationshipSide::Child, false, self::RELATED],
            'many to many parent two way' => [RelationshipType::ManyToMany, RelationshipSide::Parent, true, self::JUNCTION],
            'many to many parent one way' => [RelationshipType::ManyToMany, RelationshipSide::Parent, false, self::JUNCTION],
            'many to many child two way' => [RelationshipType::ManyToMany, RelationshipSide::Child, true, self::JUNCTION],
            'many to many child one way' => [RelationshipType::ManyToMany, RelationshipSide::Child, false, self::JUNCTION],
        ];
    }

    /**
     * @return array<string, array{?Relationship, ?RelationshipSide}>
     */
    public static function undefinedSides(): array
    {
        return [
            'no relationship' => [null, RelationshipSide::Parent],
            'no side' => [Relationship::oneToMany(relatedCollection: 'authors', key: 'writer', twoWay: true, twoWayKey: 'books'), null],
        ];
    }

    #[DataProvider('sides')]
    public function testAnIndexOnARelationshipIsAcceptedOnlyWhereItsValueIsStored(RelationshipType $type, RelationshipSide $side, bool $twoWay, ?string $reason): void
    {
        $relationship = self::attribute($type, $side, $twoWay);

        $this->assertOutcome($relationship, Index::key(key: 'by_relationship', attributes: [$relationship->key]), $reason);
    }

    #[DataProvider('sides')]
    public function testAnIndexBesideAStringIsJudgedByItsRelationship(RelationshipType $type, RelationshipSide $side, bool $twoWay, ?string $reason): void
    {
        $relationship = self::attribute($type, $side, $twoWay);

        $this->assertOutcome($relationship, Index::unique(key: 'by_title_and_relationship', attributes: ['title', $relationship->key]), $reason);
    }

    #[DataProvider('sides')]
    public function testWithoutDefinedAttributesEveryRelationshipIndexIsAccepted(RelationshipType $type, RelationshipSide $side, bool $twoWay, ?string $reason): void
    {
        $relationship = self::attribute($type, $side, $twoWay);
        $validator = $this->validator($relationship, self::SCHEMALESS);

        $this->assertTrue($validator->isValid(Index::key(key: 'by_relationship', attributes: [$relationship->key])), 'without defined attributes a relationship index must be accepted: '.$validator->getDescription());
        $this->assertTrue($validator->isValid(Index::unique(key: 'by_title_and_relationship', attributes: ['title', $relationship->key])), 'without defined attributes a relationship index beside a string must be accepted: '.$validator->getDescription());
    }

    #[DataProvider('undefinedSides')]
    public function testARelationshipWithoutADefinitionIsRefused(?Relationship $definition, ?RelationshipSide $side): void
    {
        $relationship = self::undefined($definition, $side);

        $this->assertOutcome($relationship, Index::key(key: 'by_relationship', attributes: ['writer']), self::MISSING);
        $this->assertOutcome($relationship, Index::unique(key: 'by_title_and_relationship', attributes: ['title', 'writer']), self::MISSING);
    }

    #[DataProvider('undefinedSides')]
    public function testWithoutDefinedAttributesARelationshipWithoutADefinitionIsAccepted(?Relationship $definition, ?RelationshipSide $side): void
    {
        $validator = $this->validator(self::undefined($definition, $side), self::SCHEMALESS);

        $this->assertTrue($validator->isValid(Index::key(key: 'by_relationship', attributes: ['writer'])), 'without defined attributes an undefined relationship index must be accepted: '.$validator->getDescription());
    }

    public function testTheRefusalNamesTheAttributeKeyRatherThanTheIndexSpelling(): void
    {
        $relationship = self::attribute(RelationshipType::ManyToMany, RelationshipSide::Child, true);
        $validator = $this->validator($relationship, self::CAPABILITIES);

        $this->assertFalse($validator->isValid(Index::key(key: 'by_relationship', attributes: ['BOOKS'])), 'the relationship lookup must ignore the case of the index attribute');
        $this->assertSame('Cannot index relationship "books": '.self::JUNCTION, $validator->getDescription());
    }

    public function testAnIndexWithoutRelationshipsIsAccepted(): void
    {
        $validator = $this->validator(self::attribute(RelationshipType::ManyToMany, RelationshipSide::Child, true), self::CAPABILITIES);

        $this->assertTrue($validator->isValid(Index::key(key: 'by_title', attributes: ['title'])), $validator->getDescription());
    }

    private function assertOutcome(Attribute $relationship, Index $index, ?string $reason): void
    {
        $validator = $this->validator($relationship, self::CAPABILITIES);
        $valid = $validator->isValid($index);

        if ($reason === null) {
            $this->assertTrue($valid, 'an index on a side that stores its value must be accepted: '.$validator->getDescription());

            return;
        }

        $this->assertFalse($valid, 'an index on a side that stores no value must be refused');
        $this->assertSame('Cannot index relationship "'.$relationship->key.'": '.$reason, $validator->getDescription());
    }

    /**
     * @param  list<Capability>  $capabilities
     */
    private function validator(Attribute $relationship, array $capabilities): IndexDefinition
    {
        return new IndexDefinition(
            [Attribute::string(key: 'title', size: 64), $relationship],
            [],
            Profiles::of(capabilities: $capabilities, indexLength: 768),
        );
    }

    private static function attribute(RelationshipType $type, RelationshipSide $side, bool $twoWay): Attribute
    {
        $definition = match ($type) {
            RelationshipType::OneToOne => Relationship::oneToOne(relatedCollection: 'authors', twoWay: $twoWay, twoWayKey: 'books'),
            RelationshipType::OneToMany => Relationship::oneToMany(relatedCollection: 'authors', twoWay: $twoWay, twoWayKey: 'books'),
            RelationshipType::ManyToOne => Relationship::manyToOne(relatedCollection: 'authors', twoWay: $twoWay, twoWayKey: 'books'),
            RelationshipType::ManyToMany => Relationship::manyToMany(relatedCollection: 'authors', twoWay: $twoWay, twoWayKey: 'books'),
        };
        $parent = Attribute::relationship('writer', $definition, RelationshipSide::Parent);

        if ($side === RelationshipSide::Parent) {
            return $parent;
        }

        self::assertNotNull($parent->relationship);

        return Attribute::relationship('books', $parent->relationship->inverse('books'), RelationshipSide::Child);
    }

    private static function undefined(?Relationship $relationship, ?RelationshipSide $side): Attribute
    {
        $reflection = new ReflectionClass(Attribute::class);
        $attribute = $reflection->newInstanceWithoutConstructor();
        $values = [
            'key' => 'writer',
            'type' => ColumnType::Relationship,
            'size' => null,
            'required' => false,
            'default' => null,
            'signed' => true,
            'array' => false,
            'format' => null,
            'filters' => [],
            'relationship' => $relationship,
            'side' => $side,
        ];
        foreach ($values as $name => $value) {
            $reflection->getProperty($name)->setValue($attribute, $value);
        }

        return $attribute;
    }
}
