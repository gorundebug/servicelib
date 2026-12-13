/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package config

import "github.com/gorundebug/servicelib/api"

// TypeConfig holds the metadata for a named data type referenced by stream nodes.
// TypeDefinition and TypeImport are the Go runtime's selected native binding.
type TypeConfig struct {
	Name             string                   `yaml:"name" mapstructure:"name" json:"name"`
	Type             api.DataType             `yaml:"type" mapstructure:"type" json:"type"`
	TypeDefinition   string                   `yaml:"typeDefinition,omitempty" mapstructure:"typeDefinition" json:"typeDefinition"`
	TypeImport       string                   `yaml:"typeImport,omitempty" mapstructure:"typeImport" json:"typeImport"`
	ValueType        string                   `yaml:"valueType,omitempty" mapstructure:"valueType" json:"valueType"`
	KeyType          string                   `yaml:"keyType,omitempty" mapstructure:"keyType" json:"keyType"`
	Package          string                   `yaml:"package,omitempty" mapstructure:"package" json:"package"`
	Module           string                   `yaml:"module,omitempty" mapstructure:"module" json:"module"`
	DefinitionFormat api.TypeDefinitionFormat `yaml:"definitionFormat,omitempty" mapstructure:"definitionFormat" json:"definitionFormat"`
	PublicType       bool                     `yaml:"publicType,omitempty" mapstructure:"publicType" json:"publicType"`
	TransferByValue  bool                     `yaml:"transferByValue,omitempty" mapstructure:"transferByValue" json:"transferByValue"`
	UseAlias         bool                     `yaml:"useAlias,omitempty" mapstructure:"useAlias" json:"useAlias"`
	PropertyHolder   `yaml:"-" mapstructure:"-" json:"-"`
}
